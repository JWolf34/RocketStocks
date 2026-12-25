"""Posts in Discord's component layout: the header line, the panel, the main graph, the note,
the expandable rows and the source line, and the check that a finished post is inside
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


# The lines that stand where a graph would be, saying why it is not.
GRAPH_FAILED = "The graph is unavailable: it could not be read or drawn."
GRAPH_LATE = "The graph is unavailable: it was not ready in time."
GRAPH_REFUSED = "The graph is unavailable: Discord would not take the image."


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
    note: str
    rows: tuple[Row, ...]
    as_of: tuple[str, ...]  # the source line's times
    marker: str  # closes the source line; what the post is found by
    # The main graph, the line saying why it is missing, or nothing for a post with none.
    graph: PostImage | str | None = None

    @property
    def images(self) -> tuple[PostImage, ...]:
        """The images the post shows, which are sent with it."""
        graphs = (self.graph, *(row.graph for row in self.rows))
        return tuple(graph for graph in graphs if isinstance(graph, PostImage))

    def without_images(self) -> "Layout":
        """The same post saying, where each image was, that Discord refused it."""
        def refused[G](graph: G) -> G | str:
            return GRAPH_REFUSED if isinstance(graph, PostImage) else graph

        rows = tuple(replace(row, graph=refused(row.graph)) for row in self.rows)
        return replace(self, graph=refused(self.graph), rows=rows)

    def view(self, role_ids: Sequence[int] = ()) -> discord.ui.LayoutView:
        """A new view of the post, its header line pinging `role_ids`."""
        header = " ".join([*(f"<@&{role_id}>" for role_id in role_ids), self.header])
        view = discord.ui.LayoutView(timeout=None)
        view.add_item(discord.ui.TextDisplay(header))
        view.add_item(discord.ui.Container(discord.ui.TextDisplay(self.panel), accent_colour=self.colour))
        if self.graph is not None:
            view.add_item(_graph_item(self.graph))
        view.add_item(discord.ui.TextDisplay(self.note))
        view.add_item(Collapsible(self.rows))
        view.add_item(discord.ui.TextDisplay(_SOURCE_PREFIX + _SEPARATOR.join([*self.as_of, self.marker])))
        view.stop()  # only drawn: nothing in it is pressed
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
    """`check_layout` on a layout as it will be sent, with room for its role ping, and as it
    goes again if Discord refuses its images."""
    for shown in (layout, layout.without_images()):
        check_layout(shown.view([_ANY_ROLE]).to_components(), images=len(shown.images))
