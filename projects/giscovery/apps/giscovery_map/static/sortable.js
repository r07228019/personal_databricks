// Reorder sibling elements with a drag handle. Built on Pointer Events so mouse, pen and touch share one path
// (native HTML5 drag and drop does not fire for touch in most mobile browsers). Arrow keys on the handle move
// the item one step. Siblings are the elements in the same parent with the same `data-sort-group`; onDrop gets
// their `data-sort-id` values in the new order.

const DRAG_THRESHOLD = 4; // px of movement before a press on the handle becomes a drag
const EDGE_SCROLL_ZONE = 32; // px from the scroll container edge that starts auto-scrolling
const EDGE_SCROLL_STEP = 12;

let sorting = false;

/** True while a drag is in progress; callers should not rebuild the list until it ends. */
export const isSorting = () => sorting;

function siblings(item) {
  return [...item.parentElement.children].filter((el) => el.dataset.sortGroup === item.dataset.sortGroup);
}

function adjacent(item, step) {
  const list = siblings(item);
  return list[list.indexOf(item) + step] || null;
}

const middle = (el) => {
  const r = el.getBoundingClientRect();
  return r.top + r.height / 2;
};

// Move the neighbours instead of the dragged item: the item (and the handle holding the pointer capture)
// never leaves the DOM, so the capture is not lost mid-drag
function followPointer(item, y) {
  let prev;
  while ((prev = adjacent(item, -1)) && y < middle(prev)) item.after(prev);
  let next;
  while ((next = adjacent(item, 1)) && y > middle(next)) item.before(next);
}

export function bindSortHandle(handle, item, onDrop) {
  const order = () => siblings(item).map((el) => el.dataset.sortId);
  const scroller = handle.closest('[data-sort-scroll]');

  handle.addEventListener('pointerdown', (e) => {
    if (e.button !== 0) return;
    e.preventDefault(); // no text selection or focus-steal while dragging
    handle.setPointerCapture(e.pointerId);
    const startY = e.clientY;
    const before = order().join('\n');
    let dragging = false;

    const onMove = (ev) => {
      if (!dragging) {
        if (Math.abs(ev.clientY - startY) < DRAG_THRESHOLD) return;
        dragging = true;
        sorting = true;
        item.classList.add('dragging');
        document.body.classList.add('sorting');
      }
      followPointer(item, ev.clientY);
      if (scroller) {
        const r = scroller.getBoundingClientRect();
        if (ev.clientY < r.top + EDGE_SCROLL_ZONE) scroller.scrollTop -= EDGE_SCROLL_STEP;
        else if (ev.clientY > r.bottom - EDGE_SCROLL_ZONE) scroller.scrollTop += EDGE_SCROLL_STEP;
      }
    };
    const onEnd = () => {
      handle.removeEventListener('pointermove', onMove);
      handle.removeEventListener('pointerup', onEnd);
      handle.removeEventListener('pointercancel', onEnd);
      if (!dragging) return;
      sorting = false;
      item.classList.remove('dragging');
      document.body.classList.remove('sorting');
      const after = order();
      if (after.join('\n') !== before) onDrop(after);
    };
    handle.addEventListener('pointermove', onMove);
    handle.addEventListener('pointerup', onEnd);
    handle.addEventListener('pointercancel', onEnd);
  });

  handle.addEventListener('keydown', (e) => {
    const step = { ArrowUp: -1, ArrowDown: 1 }[e.key];
    if (!step) return;
    e.preventDefault();
    const other = adjacent(item, step);
    if (!other) return;
    if (step < 0) item.after(other);
    else item.before(other);
    onDrop(order());
  });
}
