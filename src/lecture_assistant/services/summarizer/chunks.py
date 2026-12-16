import asyncio
import math
import re
from collections.abc import Callable, Coroutine
from itertools import accumulate
from typing import Any

CHUNK_CHARS = 40_000
BLOCK_CHARS = 1_000

PLAN_PROMPT = r"""
Ниже транскрипция лекции, разбитая на блоки [B0], [B1], ..., B[n] Конспект сейчас
НЕ нужен: составь план лекции в таком формате и больше ничего не выводи.

Название: <название лекции>

Разделы:
B0 | Название первого раздела
B1 | Название следующего раздела

Глоссарий:
- $\sigma$ — обозначение величины
- Правильное написание термина или фамилии

Правила:
- «Разделы» — смысловые разделы по смене темы, в порядке следования.
Число — номер первого блока раздела, первый раздел начинается с B0.
Не разрывай определение, формулировку теоремы, доказательство, в
ывод формулы, разбор примера. Раздел — законченная тема, не дроби лекцию.

- «Глоссарий» — только обозначения величин (общепринятые, в LaTeX)
и термины или фамилии в правильном написании, с исправлением ошибок
распознавания речи. Ничего не выдумывай; сомневаешься — не включай.

Транскрипция:
"""

CHUNK_NOTE = """
Ты конспектируешь фрагмент {i} из {n} лекции «{title}».
Фрагменты конспектируются отдельно и склеиваются автоматически,
поэтому правила ниже важнее остального текста:
- Не пиши заголовок первого уровня (#), даже если дальше сказано иначе.
- Заголовки второго уровня (##) ставь только для разделов плана,
которые начинаются в этом фрагменте (они отмечены ►),
дословно как в плане.{cont}
- Не пиши вступлений и итогов: фрагмент может обрываться посреди раздела.
- Используй обозначения и написание терминов из глоссария.

План лекции:
{outline}

Глоссарий:
{glossary}
"""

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
    sections = items if items and items[0][0] == 0 else [(0, ""), *items]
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


async def summarize(text: str, ask: Ask, base_prompt: str) -> str:
    if len(text) <= CHUNK_CHARS:
        return await ask(f"{base_prompt}\n{text}")

    blocks = make_blocks(text)
    numbered = "\n".join(f"[B{i}] {' '.join(b.split())}" for i, b in enumerate(blocks))

    try:
        raw = await ask(PLAN_PROMPT + numbered)
    except RuntimeError:
        raw = ""

    title, sections, glossary = parse_plan(raw, len(blocks))

    starts = [s for s, _ in sections]
    ranges = chunk_ranges([len(b) for b in blocks], starts)

    def chunk_prompt(i: int, a: int, b: int) -> str:
        outline = "\n".join(
            f"{'► ' if a <= s < b else ''}{t}" for s, t in sections if t
        )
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
        return f"{base_prompt}\n{note}\n{''.join(blocks[a:b])}"

    async with asyncio.TaskGroup() as group:
        tasks = [
            group.create_task(ask(chunk_prompt(i, a, b)))
            for i, (a, b) in enumerate(ranges)
        ]

    parts = [re.sub(r"\A#[ \t][^\n]*\n*", "", t.result().strip()) for t in tasks]
    return f"# {title or 'Конспект лекции'}\n\n" + "\n\n".join(parts) + "\n"
