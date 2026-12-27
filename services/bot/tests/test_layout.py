"""The component layout: what is sent for the rows, and the check on Discord's limits."""

from dataclasses import replace

import discord
import pytest

from rs_bot.layout import (
    ROW_GRAPH_REFUSED,
    Layout,
    OverLimit,
    PostImage,
    Row,
    check_finished,
    check_layout,
)


def _layout(rows: int = 4, *, label: str = "Activity", finding: str = "150 mentions", text: str = "open") -> Layout:
    return Layout(
        header="head",
        panel="panel",
        colour=discord.Colour.blue(),
        note="note",
        rows=tuple(Row(label, finding, text) for _ in range(rows)),
        as_of=(),
        marker="alert #1",
    )


def _check(layout: Layout, *, images: int = 0) -> None:
    check_layout(layout.view().to_components(), images=images)


def test_the_rows_are_sent_as_discords_collapsible_all_closed():
    view = _layout(1, text="figures").view()

    sent = view.to_components()[3]

    assert sent == {
        "type": 24,
        "items": [
            {
                "label": "Activity",
                "description": "150 mentions",
                "expanded": False,
                "components": [{"type": 10, "content": "figures"}],
            }
        ],
    }
    assert view.has_components_v2() and not view.is_dispatchable()


def test_a_rows_graph_is_sent_above_its_text_and_said_to_be_refused_without_images():
    image = PostImage("today.png", b"png", "shares so far")
    layout = replace(_layout(1), rows=(Row("Activity", "found", "figures", image),))

    (row,) = layout.view().to_components()[3]["items"]
    gallery, text = row["components"]

    assert gallery["items"][0]["media"]["url"] == "attachment://today.png"
    assert text == {"type": 10, "content": "figures"}
    assert layout.images == (image,) and layout.view().total_children_count == 8
    bare = layout.without_images()
    assert bare.images == () and bare.rows[0].graph == ROW_GRAPH_REFUSED
    check_finished(layout)


def test_a_post_at_the_limits_passes():
    _check(_layout(4, label="l" * 100, finding="f" * 100), images=10)


@pytest.mark.parametrize(
    ("layout", "images", "said"),
    [
        (_layout(4, text="t" * 1000), 0, "characters"),
        (_layout(4), 11, "11 images"),
        (_layout(1, label="l" * 101), 0, "label of 101"),
        (_layout(1, finding="f" * 101), 0, "description of 101"),
        (_layout(1, finding=""), 0, "description of 0"),
    ],
)
def test_a_post_over_a_limit_counting_what_is_inside_rows_is_refused(layout, images, said):
    with pytest.raises(OverLimit, match=said):
        _check(layout, images=images)


def test_what_is_inside_the_rows_is_counted_among_the_components():
    sent = _layout(4).view().to_components()
    sent[3]["items"][0]["components"] *= 32  # ten components besides these, one over in all

    with pytest.raises(OverLimit, match="41 components"):
        check_layout(sent, images=0)


def test_forty_components_are_allowed():
    # Header, container and its text, note, collapsible and source: six besides the rows' texts.
    _check(_layout(34, label="l", finding="f", text="t"))


def test_a_post_that_would_be_over_without_its_image_is_refused():
    # Inside the limit until the line saying the image was refused stands in its place.
    layout = replace(_layout(1), note="n" * 3900, graph=PostImage("graph.png", b"png", "a graph"))
    _check(layout, images=1)

    with pytest.raises(OverLimit, match="characters"):
        check_finished(layout)
