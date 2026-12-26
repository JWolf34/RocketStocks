"""Posts in Discord's component layout: the header line, the panel, its buttons, the main graph,
the note, the expandable rows and the source line, and the check that a finished post is inside
Discord's limits.

discord.py has no class for Discord's Collapsible, so this module carries a small one. When
a message is read back discord.py drops the component it does not know, so nothing a post
must be found by can sit inside the rows.
"""

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any

import discord

COLLAPSIBLE_TYPE = 24
VOLUME_COLOUR = 0xD28E05  # amber, for posts and graphs of Volume surge
MAX_COMPONENTS = 40
MAX_CHARACTERS = 4000
MAX_IMAGES = 10
MAX_ROW_TEXT = 100  # a row's label and its finding, each
_TEXT_DISPLAY_TYPE = discord.ComponentType.text_display.value
_SOURCE_PREFIX = "-# "  # Discord's small text
_SEPARATOR = " · "
# As long as a role's mention can be, so a post checked without its ping still fits with it.
_ANY_ROLE = 10**19
PAPER_TRADE_PREFIX = "paper-trade:"


def dollars(price: float | Decimal) -> str:
    return f"${price:,.2f}" if price >= 1 else f"${price:.4f}"


def short_shares(count: float) -> str:
    for unit, size in (("B", 1e9), ("M", 1e6), ("K", 1e3)):
        # 999,960 rounds to 1.0M, not 1000.0K.
        if count >= size * 0.99995:
            return f"{count / size:.1f}{unit}"
    return f"{count:,.0f}"


def source_marker(components: Sequence[object]) -> str | None:
    """The marker closing the source line, the last part of a layout; None where there is none.
    `components` is a post's top level, as built or as Discord holds it: the rows, which are
    not read back, come before it."""
    text = getattr(components[-1], "content", None) if components else None
    if not isinstance(text, str) or not text.startswith(_SOURCE_PREFIX):
        return None
    return text.removeprefix(_SOURCE_PREFIX).rsplit(_SEPARATOR, 1)[-1]


def paper_trade_button(symbol: str) -> discord.ui.Button:
    """A Report's Paper trade button, naming its stock (`trade_button` answers a press)."""
    return discord.ui.Button(
        label="Paper trade", style=discord.ButtonStyle.secondary, custom_id=f"{PAPER_TRADE_PREFIX}{symbol}"
    )


def shared_by_line(mention: str) -> str:
    """What a shared post says above itself."""
    return f"Shared by {mention}"


# The lines that stand where a graph would be, saying why it is not.
GRAPH_FAILED = "The graph is unavailable: it could not be read or drawn."
GRAPH_LATE = "The graph is unavailable: it was not ready in time."
GRAPH_REFUSED = "The graph is unavailable: Discord would not take the image."
# The same in fewer words for a row: a `/report` has little room and several rows can each say one.
ROW_GRAPH_FAILED = "Graph could not be drawn."
ROW_GRAPH_LATE = "Graph not ready in time."
ROW_GRAPH_REFUSED = "Graph refused by Discord."


@dataclass(frozen=True)
class PostImage:
    """One image of a post. `description` is its text description; None sends none."""

    filename: str
    data: bytes
    description: str | None


@dataclass(frozen=True)
class Row:
    label: str
    finding: str  # what the closed row already says, in plain text
    text: str  # what the open row holds
    # Above the text: a graph, the line saying why it is missing, or nothing for a row with none.
    graph: PostImage | str | None = None


@dataclass(frozen=True)
class Layout:
    header: str
    panel: str
    colour: discord.Colour
    note: str | None  # None for a reply, which has none
    rows: tuple[Row, ...]
    as_of: tuple[str, ...]  # the source line's times
    marker: str | None  # closes the source line; what the post is found by, when it is looked for
    # The main graph, the line saying why it is missing, or nothing for a post with none.
    graph: PostImage | str | None = None
    paper_trade: str | None = None  # the stock its Paper trade button names, when it has one

    @property
    def images(self) -> tuple[PostImage, ...]:
        """The images the post shows, which are sent with it."""
        graphs = (self.graph, *(row.graph for row in self.rows))
        return tuple(graph for graph in graphs if isinstance(graph, PostImage))

    def without_images(self) -> "Layout":
        """The same post saying, where each image was, that Discord refused it."""
        def refused[G](graph: G, line: str) -> G | str:
            return line if isinstance(graph, PostImage) else graph

        rows = tuple(replace(row, graph=refused(row.graph, ROW_GRAPH_REFUSED)) for row in self.rows)
        return replace(self, graph=refused(self.graph, GRAPH_REFUSED), rows=rows)

    def items(
        self, role_ids: Sequence[int] = (), *, shared_by: str | None = None, share: discord.ui.Button | None = None
    ) -> "list[discord.ui.Item[discord.ui.LayoutView]]":
        """A new set of the post's parts, its header line pinging `role_ids`. `shared_by` stands
        above it, and `share` is the Share button under its panel, before Paper trade."""
        header = " ".join([*(f"<@&{role_id}>" for role_id in role_ids), self.header])
        items: list[discord.ui.Item[discord.ui.LayoutView]] = []
        if shared_by is not None:
            items.append(discord.ui.TextDisplay(shared_by))
        items.append(discord.ui.TextDisplay(header))
        items.append(discord.ui.Container(discord.ui.TextDisplay(self.panel), accent_colour=self.colour))
        buttons = [] if share is None else [share]
        if self.paper_trade is not None:
            buttons.append(paper_trade_button(self.paper_trade))
        if buttons:
            items.append(discord.ui.ActionRow(*buttons))
        if self.graph is not None:
            items.append(_graph_item(self.graph))
        if self.note is not None:
            items.append(discord.ui.TextDisplay(self.note))
        items.append(Collapsible(self.rows))
        source = self.as_of if self.marker is None else (*self.as_of, self.marker)
        items.append(discord.ui.TextDisplay(_SOURCE_PREFIX + _SEPARATOR.join(source)))
        return items

    def view(
        self, role_ids: Sequence[int] = (), *, shared_by: str | None = None, share: discord.ui.Button | None = None
    ) -> discord.ui.LayoutView:
        """A new view of the post as `items` has it."""
        view = discord.ui.LayoutView(timeout=None)
        for item in self.items(role_ids, shared_by=shared_by, share=share):
            view.add_item(item)
        view.stop()  # only drawn: a Paper trade press is answered by its name (`trade_button`)
        return view


def _graph_item(graph: PostImage | str) -> discord.ui.Item[discord.ui.LayoutView]:
    """The image, or the line saying why there is none."""
    if isinstance(graph, str):
        return discord.ui.TextDisplay(graph)
    item = discord.MediaGalleryItem(f"attachment://{graph.filename}", description=graph.description)
    return discord.ui.MediaGallery(item)


def _row_items(row: Row) -> list[discord.ui.Item[discord.ui.LayoutView]]:
    shown = [] if row.graph is None else [_graph_item(row.graph)]
    return [*shown, discord.ui.TextDisplay(row.text)]


class Collapsible(discord.ui.Item[discord.ui.LayoutView]):
    """Rows that start closed, each showing its label and finding until it is opened."""

    def __init__(self, rows: Sequence[Row]) -> None:
        super().__init__()
        self.rows = tuple(rows)

    @property
    def type(self) -> discord.ComponentType:
        return discord.enums.try_enum(discord.ComponentType, COLLAPSIBLE_TYPE)

    def _is_v2(self) -> bool:
        return True

    @property
    def _total_count(self) -> int:
        return 1 + sum(len(_row_items(row)) for row in self.rows)  # itself and what each row holds

    def to_component_dict(self) -> dict[str, Any]:
        return {
            "type": COLLAPSIBLE_TYPE,
            "items": [
                {
                    "label": row.label,
                    "description": row.finding,
                    "expanded": False,
                    "components": [item.to_component_dict() for item in _row_items(row)],
                }
                for row in self.rows
            ],
        }


class OverLimit(ValueError):
    """A finished post Discord would not take as it is."""


def _walk(node: Any) -> Iterator[dict[str, Any]]:
    """Every object in a post as it is sent, the rows' own contents included."""
    if isinstance(node, dict):
        yield node
        node = list(node.values())
    if isinstance(node, list):
        for child in node:
            yield from _walk(child)


def check_layout(components: list[dict[str, Any]], *, images: int) -> None:
    """Raise OverLimit unless a post of these components, as sent, and that many images is
    inside Discord's limits. Discord counts what is inside rows, so this does too."""
    found = list(_walk(components))
    count = sum("type" in node for node in found)
    if count > MAX_COMPONENTS:
        raise OverLimit(f"{count} components, over {MAX_COMPONENTS}")
    characters = 0
    for node in found:
        if node.get("type") == _TEXT_DISPLAY_TYPE:
            characters += len(node["content"])
        if "expanded" in node:  # a row
            for key in ("label", "description"):
                if not 0 < len(node[key]) <= MAX_ROW_TEXT:
                    raise OverLimit(f"a row {key} of {len(node[key])} characters")
                characters += len(node[key])
    if characters > MAX_CHARACTERS:
        raise OverLimit(f"{characters} characters, over {MAX_CHARACTERS}")
    if images > MAX_IMAGES:
        raise OverLimit(f"{images} images, over {MAX_IMAGES}")


def check_finished(layout: Layout) -> None:
    """`check_layout` on a layout at its largest as it will be sent, with room for its role
    ping or, on a Report, for Share and the line saying who shared it, and as it goes again if
    Discord refuses its images."""
    report = layout.paper_trade is not None
    roles = () if report else (_ANY_ROLE,)
    shared_by = shared_by_line(f"<@{_ANY_ROLE}>") if report else None
    for shown in (layout, layout.without_images()):
        share: discord.ui.Button | None = discord.ui.Button(label="Share") if report else None
        view = shown.view(roles, shared_by=shared_by, share=share)
        check_layout(view.to_components(), images=len(shown.images))
