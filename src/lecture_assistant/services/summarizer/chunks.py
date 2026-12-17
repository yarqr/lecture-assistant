import asyncio
import math
import re
from collections.abc import Callable, Coroutine
from itertools import accumulate
from typing import Any

from lecture_assistant.services.summarizer.config import (
    CHUNK_NOTE,
    PLAN_PROMPT,
    SINGLE_NOTE,
    TAIL,
)

CHUNK_CHARS = 40_000
BLOCK_CHARS = 1_000

Ask = Callable[[str], Coroutine[Any, Any, str]]


def make_blocks(text: str) -> list[str]:
    """Склеивает строки транскрипта (фразы SpeechKit) в блоки ~BLOCK_CHARS."""

    blocks, current = [], ""
    for line in text.splitlines():
        if line.strip():
            current += line.strip() + "\n"
            if len(current) >= BLOCK_CHARS:
                blocks.append(current)
                current = ""
    return [*blocks, current] if current else blocks


def parse_plan(raw: str, block_count: int) -> tuple[str, list[tuple[int, str]], str]:
    """Возвращает (название, [(первый блок, название раздела)], глоссарий).

    Мусор в ответе модели не фатален: без разделов лекция режется по размеру.
    """
    title = re.search(r"^Название:\s*(.+)$", raw, re.MULTILINE)
    found = {
        int(m[1]): m[2].strip()
        for m in re.finditer(r"^\[?B(\d+)\]?\s*\|\s*(.+)$", raw, re.MULTILINE)
        if int(m[1]) < block_count
    }
    items = sorted(found.items())
    sections = [(0, items[0][1] if items else ""), *items[1:]]
    glossary = re.search(r"Глоссарий:\s*(.*)", raw, re.DOTALL)
    return (
        title[1].strip() if title else "",
        sections,
        glossary[1].strip() if glossary else "",
    )


def chunk_ranges(sizes: list[int], starts: list[int]) -> list[tuple[int, int]]:
    """Диапазоны блоков [a, b): границы на началах разделов, мелкие разделы
    объединяются до CHUNK_CHARS, раздел крупнее CHUNK_CHARS режется поровну."""
    prefix = [0, *accumulate(sizes)]
    pieces: list[tuple[int, int]] = []
    for a, b in zip(starts, [*starts[1:], len(sizes)], strict=True):
        step = math.ceil((b - a) / math.ceil((prefix[b] - prefix[a]) / CHUNK_CHARS))
        pieces += [(i, min(i + step, b)) for i in range(a, b, step)]

    ranges: list[tuple[int, int]] = []
    for a, b in pieces:
        if ranges and prefix[b] - prefix[ranges[-1][0]] <= CHUNK_CHARS:
            ranges[-1] = (ranges[-1][0], b)
        else:
            ranges.append((a, b))
    return ranges


def build_prompt(base: str, note: str, text: str) -> str:
    return f"{base}\n{note}\n<транскрипция>\n{text}\n</транскрипция>\n\n{TAIL}"


def normalize_math(md: str) -> str:
    """Модель иногда пишет \\( \\) и \\[ \\] вместо $ и $$: приводим к одному виду."""
    md = re.sub(
        r"(?<!\\)\\\[(.+?)(?<!\\)\\\]",
        lambda m: f"\n\n$$\n{m[1].strip()}\n$$\n\n",
        md,
        flags=re.S,
    )
    md = re.sub(
        r"(?<!\\)\\\((.+?)(?<!\\)\\\)", lambda m: f"${m[1].strip()}$", md, flags=re.S
    )
    return re.sub(r"\n{3,}", "\n\n", md)


def looks_cut(md: str) -> bool:
    """Нечётное число $, $$ или ``` значит,
    что ответ оборван посреди формулы или блока."""
    return (
        md.count("$$") % 2 == 1
        or md.replace("$$", "").count("$") % 2 == 1
        or md.count("```") % 2 == 1
    )


async def ask_md(prompt: str, ask: Ask) -> str:
    """Пробуем 3 раза причесать непрерванный конспект."""
    md = ""

    for _ in range(3):
        md = normalize_math(await ask(prompt))
        if not looks_cut(md):
            break

    return md


def build_chunk_prompt(
    base_prompt: str,
    i: int,
    a: int,
    b: int,
    blocks: list[str],
    ranges: list[tuple[int, int]],
    sections: list[tuple[int, str]],
    title: str,
    glossary: str,
) -> str:
    starts = [s for s, _ in sections]

    outline = "\n".join(f"{'► ' if a <= s < b else ''}{t}" for s, t in sections if t)

    previous = [t for s, t in sections if s < a and t][-1:]

    cont = ""
    if a not in starts and previous:
        cont = (
            f" Фрагмент начинается с продолжения раздела "
            f"«{previous[0]}»: не повторяй его заголовок."
        )

    note = CHUNK_NOTE.format(
        i=i + 1,
        n=len(ranges),
        title=title or "без названия",
        cont=cont,
        outline=outline or "(план не составлен)",
        glossary=glossary or "(пусто)",
    )

    return build_prompt(base_prompt, note, "".join(blocks[a:b]))


async def summarize(text: str, ask: Ask, base_prompt: str) -> str:

    if len(text) <= CHUNK_CHARS:
        prompt = build_prompt(base_prompt, SINGLE_NOTE, text)
        return await ask_md(prompt, ask)

    blocks = make_blocks(text)

    numbered = "\n".join(f"[B{i}] {' '.join(b.split())}" for i, b in enumerate(blocks))

    plan_prompt = PLAN_PROMPT.format(last=len(blocks) - 1)
    plan_prompt += f"\n<транскрипция>\n{numbered}\n</транскрипция>"

    try:
        raw = await ask(PLAN_PROMPT + numbered)
    except RuntimeError:
        raw = ""

    title, sections, glossary = parse_plan(
        raw,
        len(blocks),
    )

    starts = [s for s, _ in sections]
    ranges = chunk_ranges([len(b) for b in blocks], starts)

    prompts = [
        build_chunk_prompt(
            base_prompt=base_prompt,
            i=i,
            a=a,
            b=b,
            blocks=blocks,
            ranges=ranges,
            sections=sections,
            title=title,
            glossary=glossary,
        )
        for i, (a, b) in enumerate(ranges)
    ]

    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(ask_md(prompt, ask)) for prompt in prompts]

    parts = [re.sub(r"\A#[ \t][^\n]*\n*", "", task.result().strip()) for task in tasks]

    return f"# {title or 'Конспект лекции'}\n\n" + "\n\n".join(parts) + "\n"
