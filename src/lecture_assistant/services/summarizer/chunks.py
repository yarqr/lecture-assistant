"""Разбиение транскрипции лекции на чанки и формирование конспекта через LLM."""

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

CHUNK_CHARS = 16_000
BLOCK_CHARS = 1_000

Ask = Callable[[str], Coroutine[Any, Any, str]]


def make_blocks(text: str) -> list[str]:
    """Разделяет транскрипцию на блоки по размеру.

    :param text: транскрипция

    :return: list[str] - массив из блоков
    """
    blocks, current = [], ""
    for line in text.splitlines():
        if line.strip():
            current += line.strip() + "\n"
            if len(current) >= BLOCK_CHARS:
                blocks.append(current)
                current = ""
    return blocks + [current] if current else blocks


def parse_plan(raw: str, block_count: int) -> tuple[str, list[tuple[int, str]], str]:
    """Разбирает ответ LLM с планом лекции.

    :param block_count:
    :param raw: план следующего формата:

        Название: name
        [B0] | intro
        [Bi] | header1
        [Bj] | header2
        Глоссарий:
        термин - определение

    :return: кортеж с названием лекции, смысловыми частями и глоссарием
        Пример:

        (
            name,
            [
                (0, intro)
                (i, header1)
                (j, header2)
            ],

            термин - определение

        )

    """
    title = re.search(r"^Название:\s*(.+)$", raw, re.MULTILINE)
    found = {
        int(m[1]): m[2].strip()
        for m in re.finditer(r"^\[?B(\d+)\]?\s*\|\s*(.+)$", raw, re.MULTILINE)
        if int(m[1]) < block_count
    }
    items = sorted(found.items())
    sections = items if items and items[0][0] == 0 else [(0, "")] + items
    glossary = re.search(r"Глоссарий:\s*(.*)", raw, re.DOTALL)
    return (
        title[1].strip() if title else "",
        sections,
        glossary[1].strip() if glossary else "",
    )


def chunk_ranges(sizes: list[int], starts: list[int]) -> list[tuple[int, int]]:
    """Делит блоки на чанки, не разрывая смысловые разделы.

    :param sizes: количество символов в каждом блоке кода
    :param starts: индексы блоков, которые являются началом смыслового раздела
    :return: [(a, b), ..., (a, b)] - блоки, которые попадут в отдельный чанк
    Пример:
    [
        (0, 2) - первый чанк состоит из блоков B0, B1
        (2, 5) - второй чанк состоит из B2, B3, B4
    ]
    """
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
    """Собирает финальный промпт для чанка лекции.

    :param base: базовый промпт
    :param note: пояснение для чанка (части)
    :param text: транскрипция части
    :return: финальный промпт для чанка (части) лекции
    """
    return f"{base}\n{note}\n<транскрипция>\n{text}\n</транскрипция>\n\n{TAIL}"


async def ask_md(prompt: str, ask: Ask) -> str:
    r"""Выполняет промпт к LLM и приводит LaTeX в ответе к единому виду.

    :param prompt: промпт к LLM
    :param ask: функция, принимающая на вход строку, и возвращающая строку

    Выполняем промпт к LLM и форматируем полученный результат, так как
    модель иногда пишет \\( \\) и \\[ \\] вместо $ и $$,
    нужно привести LaTeX к одному виду.

    :return: отформатированный результат запроса
    """
    md = await ask(prompt)
    md = re.sub(
        r"(?<!\\)\\\[((?:(?!\n\n).)+?)(?<!\\)\\\]",
        lambda m: f"\n\n$$\n{m[1].strip()}\n$$\n\n",
        md,
        flags=re.S,
    )
    md = re.sub(
        r"(?<!\\)\\\(((?:(?!\n\n).)+?)(?<!\\)\\\)",
        lambda m: f"${m[1].strip()}$",
        md,
        flags=re.S,
    )
    return re.sub(r"\n{3,}", "\n\n", md)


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
    """Формирует промпт для одного чанка лекции.

    :param base_prompt: промпт
    :param i: номер текущей части
    :param a: индекс первого блока в части
    :param b: индекс первого блока после этой части
    (последний блок, но не включительно)
    :param blocks: блоки, на которые разбита лекция
    :param ranges: диапазаоны частей -
    результат функции chunk_ranges
    :param sections: смысловые разделы
    :param title: название лекции
    :param glossary: глоссарий

    Функция создает промпт для каждого отдельного чанка (части)

    :return: markdown для этой части (чанка) конспекта
    """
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
    """Формирует конспект лекции по транскрипции.

    :param text: полный текст (транскрипция) лекции
    :param ask: функция, отправляющая запросы к LLM
    :param base_prompt: основной промпт

    Основная функция файла. Управляет разбиением лекции на части,
    отправкой запросов к LLM, финальным составлением конспекта.

    :return: markdown конспект лекции
    """
    if len(text) <= CHUNK_CHARS:
        prompt = build_prompt(base_prompt, SINGLE_NOTE, text)
        return await ask_md(prompt, ask)

    blocks = make_blocks(text)

    numbered_blocks = []

    for i, block in enumerate(blocks):
        cleaned_block = " ".join(block.split())
        numbered_block = f"[B{i}] {cleaned_block}"

        numbered_blocks.append(numbered_block)

    numbered = "\n".join(numbered_blocks)

    plan_prompt = PLAN_PROMPT.format(last=len(blocks) - 1)
    plan_prompt += f"\n<транскрипция>\n{numbered}\n</транскрипция>"

    try:
        raw = await ask(plan_prompt)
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
