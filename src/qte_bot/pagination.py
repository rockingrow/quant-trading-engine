"""One pagination pattern for every list the bot shows.

A command's reply that can grow — with the symbols, the strategies, the
positions — is described as a :class:`Paginator`: a headline, some
:class:`Section` s and a footer. The paginator cuts it into pages that each fit
one iPhone 14 Pro screen, and a :class:`PageStore` serves them behind Prev/Next
buttons in a single message. A new list command needs no paging code of its own.
A reply the operator picks from is a :class:`ChoiceMenu`, the same thing with a
button for each choice.

Pages are measured in the lines a phone actually draws, not in rows or
characters: a long strategy name or a wide table row wraps, and counts for
every line it takes.

Two consequences worth knowing:

* The pages of a reply are kept in memory, as they were when the command ran.
  Turning a page never repeats the command — a FLAT report or a demo drill must
  not run again — and after a restart of the bot a button says the list expired.
* ``/closed`` is the exception: its rows are paged by Postgres, so it asks for
  one screenful at a time, sends it whole and only borrows the buttons from here.
"""

from __future__ import annotations

import html
import math
import re
import secrets
import textwrap
import unicodedata
from abc import ABC, abstractmethod
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from functools import cached_property
from typing import Any

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from qte_bot.tables import COLUMN_SEPARATOR, render_table, truncated
from qte_shared.notifications.telegram_sink import boxed

#: Callback data of a page button: ``pg:{token}:{page number}``.
CALLBACK_PREFIX = "pg"

#: Replies whose pages stay turnable. The oldest is forgotten first.
STORED_REPLIES = 200

#: Added to a section's heading on the pages it carries over to.
CONTINUED_MARK = " (cont.)"

_MARKUP_TAG = re.compile(r"<[^>]*>")


def _visible(markup: str) -> str:
    """What the chat shows for *markup*: no tags, entities read back."""
    return html.unescape(_MARKUP_TAG.sub("", markup))


def _widened(text_line: str) -> str:
    """*text_line* with every double-width glyph counted as two characters."""
    return "".join(
        character * 2 if unicodedata.east_asian_width(character) in ("W", "F") else character
        for character in text_line
    )


@dataclass(frozen=True)
class Screen:
    """How much of a message one phone screen shows without scrolling."""

    line_budget: int
    prose_columns: int
    mono_columns: int

    def prose_height(self, markup: str) -> int:
        """Lines *markup* takes as ordinary message text, which wraps on words.

        A line carrying ``<code>`` is measured at the monospace width: Telegram
        draws that span in the wider font.
        """
        if not markup:
            return 0
        total = 0
        for text_line in markup.split("\n"):
            columns = self.mono_columns if "<code>" in text_line else self.prose_columns
            total += max(1, len(textwrap.wrap(_widened(_visible(text_line)), columns)))
        return total

    def mono_height(self, markup: str) -> int:
        """Lines *markup* takes inside a ``<pre>`` block, which wraps anywhere."""
        return sum(
            max(1, math.ceil(len(_widened(text_line)) / self.mono_columns))
            for text_line in _visible(markup).split("\n")
        )


#: 393 x 852 points at Telegram's default text size, less the navigation bar,
#: the input field and the row of page buttons.
IPHONE_14_PRO = Screen(line_budget=26, prose_columns=38, mono_columns=34)


class Section(ABC):
    """A run of entries that may be cut between any two of them.

    ``heading`` is repeated on every page the section carries over to, so no
    page shows entries without saying what they are. ``starts_page`` keeps the
    section off the page before it; ``keep_together`` moves it to the next page
    rather than cutting it, when it fits one.
    """

    keep_together = False

    def __init__(
        self, entries: Sequence[Any], *, heading: str = "", starts_page: bool = False
    ) -> None:
        self.entries = list(entries)
        self.heading = heading
        self.starts_page = starts_page

    def titled(self, *, continued: bool) -> str:
        """The heading as a page prints it; empty when the section has none."""
        if not self.heading or not continued:
            return self.heading
        return f"{self.heading}{CONTINUED_MARK}"

    def overhead(self, screen: Screen) -> int:
        """Lines every page spends on this section before its first entry."""
        # Measured at its longest, so a carried-over page is never a line over.
        return screen.prose_height(self.titled(continued=True))

    @abstractmethod
    def height(self, screen: Screen, list_entry: Any) -> int:
        """Lines one entry takes."""

    @abstractmethod
    def render(self, entries: Sequence[Any]) -> str:
        """The markup for the entries one page shows, without the heading."""

    def fitted(self, screen: Screen, list_entry: Any, page_room: int) -> Any:
        """*entry*, cut down if it alone is taller than a page."""
        return list_entry


class TextSection(Section):
    """Lines of ordinary text. An entry is escaped markup and may span lines."""

    def height(self, screen: Screen, list_entry: str) -> int:
        return screen.prose_height(list_entry)

    def render(self, entries: Sequence[str]) -> str:
        return "\n".join(entries)

    def fitted(self, screen: Screen, list_entry: str, page_room: int) -> str:
        if self.height(screen, list_entry) <= page_room:
            return list_entry
        # The tags are dropped with the tail, so none is left unclosed.
        shortened = truncated(_visible(list_entry), screen.prose_columns * max(1, page_room - 1))
        while (
            len(shortened) > 1
            and screen.prose_height(html.escape(shortened, quote=False)) > page_room
        ):
            shortened = truncated(shortened, len(shortened) * 3 // 4)
        return html.escape(shortened, quote=False)


class TableSection(Section):
    """A :func:`~qte_bot.tables.render_table`, its header repeated on each page."""

    def __init__(
        self,
        headers: Sequence[str],
        table_rows: Sequence[Sequence[Any]],
        *,
        aligns: Sequence[str] | None = None,
        max_widths: Sequence[int | None] | None = None,
        heading: str = "",
        starts_page: bool = False,
    ) -> None:
        super().__init__(table_rows, heading=heading, starts_page=starts_page)
        self._headers = tuple(headers)
        self._aligns = aligns
        self._max_widths = max_widths
        # Sized over every row, so a page's own columns are never wider than
        # what its height was worked out from.
        column_caps = list(max_widths) if max_widths else [None] * len(headers)
        widths = [
            max(
                len(
                    truncated(
                        "" if cell_value is None else str(cell_value), column_caps[column_index]
                    )
                )
                for cell_value in [
                    header,
                    *(
                        table_row[column_index]
                        for table_row in table_rows
                        if column_index < len(table_row)
                    ),
                ]
            )
            for column_index, header in enumerate(headers)
        ]
        self._row_width = sum(widths) + len(COLUMN_SEPARATOR) * (len(widths) - 1)

    def _row_height(self, screen: Screen) -> int:
        return max(1, math.ceil(self._row_width / screen.mono_columns))

    def overhead(self, screen: Screen) -> int:
        # The header line, the rule under it, and the block's own padding.
        return super().overhead(screen) + 2 * self._row_height(screen) + 1

    def height(self, screen: Screen, list_entry: Sequence[Any]) -> int:
        return self._row_height(screen)

    def render(self, entries: Sequence[Sequence[Any]]) -> str:
        return render_table(
            self._headers, entries, aligns=self._aligns, max_widths=self._max_widths
        )


class BoxSection(Section):
    """A preformatted box, cut only when it is taller than a page by itself."""

    keep_together = True

    def __init__(self, title_line: str, entries: Sequence[str]) -> None:
        super().__init__(entries)
        self._title_line = title_line

    def overhead(self, screen: Screen) -> int:
        return screen.mono_height(self._title_line) + 1

    def height(self, screen: Screen, list_entry: str) -> int:
        return screen.mono_height(list_entry)

    def render(self, entries: Sequence[str]) -> str:
        return boxed("\n".join([self._title_line, *entries]))


class Paginator:
    """A reply as pages of one screen each.

    ``headline`` and ``footer`` are on every page, so they stay short; anything
    that should be read once, or that can grow, is a section.
    """

    def __init__(
        self,
        headline: str = "",
        sections: Sequence[Section] = (),
        *,
        footer: str = "",
        screen: Screen = IPHONE_14_PRO,
    ) -> None:
        self.headline = headline
        self.sections = [section for section in sections if section.entries]
        self.footer = footer
        self.screen = screen

    @cached_property
    def page_texts(self) -> list[str]:
        screen = self.screen
        # One line is held back for the "Page 2/5" mark.
        page_room = max(
            4,
            screen.line_budget
            - screen.prose_height(self.headline)
            - screen.prose_height(self.footer)
            - 1,
        )
        page_blocks: list[list[str]] = [[]]
        used_lines = 0
        for section in self.sections:
            if section.starts_page and used_lines:
                page_blocks.append([])
                used_lines = 0
            overhead = section.overhead(screen)
            if section.keep_together and used_lines:
                section_height = overhead + sum(
                    section.height(screen, member) for member in section.entries
                )
                if section_height <= page_room < used_lines + section_height:
                    page_blocks.append([])
                    used_lines = 0
            page_entries: list[Any] = []
            continued = False

            for list_entry in section.entries:
                list_entry = section.fitted(screen, list_entry, max(1, page_room - overhead))
                entry_height = section.height(screen, list_entry)
                line_cost = entry_height if page_entries else overhead + entry_height
                if used_lines and used_lines + line_cost > page_room:
                    if page_entries:
                        page_blocks[-1].append(self._block(section, page_entries, continued))
                        continued = True
                        page_entries = []
                    page_blocks.append([])
                    used_lines = 0
                    line_cost = overhead + entry_height
                page_entries.append(list_entry)
                used_lines += line_cost
            page_blocks[-1].append(self._block(section, page_entries, continued))

        return [self._framed(blocks) for blocks in page_blocks]

    def _framed(self, blocks: list[str]) -> str:
        """One message: *blocks* between the headline and the footer."""
        page_parts = [self.headline, *blocks, self.footer]
        return "\n".join(page_part for page_part in page_parts if page_part)

    @staticmethod
    def _block(section: Section, page_entries: list[Any], continued: bool) -> str:
        content = section.render(page_entries)
        heading = section.titled(continued=continued)
        return f"{heading}\n{content}" if heading else content

    def choice_rows(self, number: int) -> list[list[InlineKeyboardButton]]:
        """The buttons page *number* carries above Prev/Next; a plain list has none."""
        return []

    def render_whole(self) -> str:
        """Everything in one message, however tall, for a reply its source pages.

        A database page is already the cut: cutting it again would leave rows
        that no button reaches.
        """
        return self._framed(
            [self._block(section, section.entries, False) for section in self.sections]
        )

    def render_page(self, number: int) -> str:
        """Page *number* (from 0), marked with where it sits when there are several."""
        number = min(max(0, number), len(self.page_texts) - 1)
        if len(self.page_texts) == 1:
            return self.page_texts[0]
        return f"{self.page_texts[number]}\n{page_mark(number, len(self.page_texts))}"


@dataclass(frozen=True)
class Choice:
    """One button: what it says, and the callback data it sends."""

    label: str
    callback_data: str


#: Rows of choices on one page, and the text lines each takes from the screen.
CHOICE_ROWS_PER_PAGE = 7
LINES_PER_CHOICE_ROW = 2


class ChoiceMenu(Paginator):
    """A reply whose choices are buttons, a page of them at a time.

    ``pinned`` stay on every page, one a row, above the rest. The text and the
    choices are paged separately, so the shorter one keeps showing its last page.
    """

    def __init__(
        self,
        headline: str = "",
        sections: Sequence[Section] = (),
        *,
        choices: Sequence[Choice],
        pinned: Sequence[Choice] = (),
        columns: int = 1,
        footer: str = "",
        screen: Screen = IPHONE_14_PRO,
    ) -> None:
        self._pinned = [[choice] for choice in pinned]
        rows = [
            list(choices[begins : begins + columns]) for begins in range(0, len(choices), columns)
        ]
        self._choice_pages = [
            rows[begins : begins + CHOICE_ROWS_PER_PAGE]
            for begins in range(0, len(rows), CHOICE_ROWS_PER_PAGE)
        ] or [[]]
        tallest = len(self._pinned) + len(self._choice_pages[0])
        super().__init__(
            headline,
            sections,
            footer=footer,
            screen=replace(screen, line_budget=screen.line_budget - LINES_PER_CHOICE_ROW * tallest),
        )

    @cached_property
    def page_texts(self) -> list[str]:
        texts = super().page_texts
        return texts + texts[-1:] * (len(self._choice_pages) - len(texts))

    def choice_rows(self, number: int) -> list[list[InlineKeyboardButton]]:
        shown = self._choice_pages[min(number, len(self._choice_pages) - 1)]
        return [
            [
                InlineKeyboardButton(text=choice.label, callback_data=choice.callback_data)
                for choice in row
            ]
            for row in (*self._pinned, *shown)
        ]


def page_mark(number: int, page_count: int) -> str:
    return f"Page {number + 1}/{page_count}"


def page_keyboard(
    number: int, page_count: int, callback_for: Callable[[int], str]
) -> InlineKeyboardMarkup | None:
    """Prev/Next for page *number*, or ``None`` when one page is all there is.

    ``callback_for`` maps a target page number to its callback-data string.
    """
    buttons: list[InlineKeyboardButton] = []
    if number > 0:
        buttons.append(InlineKeyboardButton(text="◀ Prev", callback_data=callback_for(number - 1)))
    if number + 1 < page_count:
        buttons.append(InlineKeyboardButton(text="Next ▶", callback_data=callback_for(number + 1)))
    return InlineKeyboardMarkup(inline_keyboard=[buttons]) if buttons else None


class PageStore:
    """The replies whose pages can still be turned.

    Both methods return the ``text`` and ``reply_markup`` to send or edit with.
    """

    def __init__(self, capacity: int = STORED_REPLIES) -> None:
        self._capacity = capacity
        self._replies: OrderedDict[str, Paginator] = OrderedDict()

    def publish(self, paginator: Paginator) -> dict[str, Any]:
        """The first page of a new reply, kept if there are more behind it."""
        # Random rather than counted: a button left from before a restart must
        # miss, not open some other reply.
        reply_token = secrets.token_hex(6)
        if len(paginator.page_texts) > 1:
            self._replies[reply_token] = paginator
            while len(self._replies) > self._capacity:
                self._replies.popitem(last=False)
        return self._rendered(reply_token, paginator, 0)

    def turn(self, callback_data: str) -> dict[str, Any] | None:
        """The page a button asks for, or ``None`` when its reply is forgotten."""
        try:
            prefix, reply_token, wanted = callback_data.split(":")
            number = int(wanted)
        except ValueError:
            return None
        paginator = self._replies.get(reply_token)
        if prefix != CALLBACK_PREFIX or paginator is None:
            return None
        self._replies.move_to_end(reply_token)
        return self._rendered(reply_token, paginator, number)

    @staticmethod
    def _rendered(reply_token: str, paginator: Paginator, number: int) -> dict[str, Any]:
        number = min(max(0, number), len(paginator.page_texts) - 1)
        keyboard = page_keyboard(
            number,
            len(paginator.page_texts),
            lambda target: f"{CALLBACK_PREFIX}:{reply_token}:{target}",
        )
        choice_rows = paginator.choice_rows(number)
        if choice_rows:
            page_rows = keyboard.inline_keyboard if keyboard else []
            keyboard = InlineKeyboardMarkup(inline_keyboard=[*choice_rows, *page_rows])
        return {"text": paginator.render_page(number), "reply_markup": keyboard}
