// Reorder sibling elements with a drag handle. Built on Pointer Events so mouse, pen and touch share one path
// (native HTML5 drag and drop does not fire for touch in most mobile browsers). Arrow keys on the handle move
// the item one step. Siblings are the elements in the same parent with the same `data-sort-group`; onDrop gets
// their `data-sort-id` values in the new order.
//
// The dragged item follows the pointer with a transform; the neighbours it passes slide out of the way (FLIP:
// move in the DOM, then animate from the old position), and on release the item glides into its slot. Under
// prefers-reduced-motion everything snaps instead.

const DRAG_THRESHOLD = 4; // px of movement before a press on the handle becomes a drag
const EDGE_SCROLL_ZONE = 32; // px from the scroll container edge that starts auto-scrolling
const EDGE_SCROLL_STEP = 12;
const SLIDE_MS = 150;

const reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)');

// True from the start of a drag (or a keyboard move) until onDrop has run, including the settle animation
let sorting = false;
let keyboardMove = null; // {handle, timer} while keyboard moves wait for their animation to finish

/**
 * True while a drag is in progress; callers should not rebuild the list until it ends. A `sortend` event is
 * dispatched on document afterwards (after onDrop, if the order changed) so skipped rebuilds can catch up.
 */
export const isSorting = () => sorting;

function endSorting(onDrop, ids) {
  sorting = false;
  if (ids) onDrop(ids);
  document.dispatchEvent(new Event('sortend'));
}

function siblings(item) {
  return [...item.parentElement.children].filter((el) => el.dataset.sortGroup === item.dataset.sortGroup);
}

function adjacent(item, step) {
  const list = siblings(item);
  return list[list.indexOf(item) + step] || null;
}

// FLIP: animate an element that has just been moved in the DOM from where it was drawn before the move
function slideFrom(el, oldTop) {
  if (reducedMotion.matches) return;
  const dy = oldTop - el.getBoundingClientRect().top;
  if (dy) el.animate([{ transform: `translateY(${dy}px)` }, { transform: 'none' }], { duration: SLIDE_MS, easing: 'ease-out' });
}

// Move a neighbour across the dragged item, keeping it visually continuous. Returns how far the item's
// layout position shifted, so the caller can keep the item under the pointer
function swap(item, other, step) {
  const oldTop = other.getBoundingClientRect().top; // includes any slide still running
  for (const animation of other.getAnimations()) animation.cancel();
  const itemOffset = item.offsetTop;
  if (step < 0) item.after(other);
  else item.before(other);
  slideFrom(other, oldTop);
  return item.offsetTop - itemOffset;
}

export function bindSortHandle(handle, item, onDrop) {
  const order = () => siblings(item).map((el) => el.dataset.sortId);
  const scroller = handle.closest('[data-sort-scroll]');

  handle.addEventListener('pointerdown', (e) => {
    if (e.button !== 0 || sorting) return;
    e.preventDefault(); // no text selection or focus-steal while dragging
    handle.setPointerCapture(e.pointerId);
    const startY = e.clientY;
    const before = order().join('\n');
    let dragging = false;
    let grabOffset = 0; // pointer distance from the item's top edge
    let shift = 0; // translateY currently applied to the item

    // Swap with neighbours the item's leading edge has passed the middle of (offsetTop/offsetHeight are layout
    // values, so neighbours still sliding do not move the thresholds and cause swaps back and forth)
    const follow = (y) => {
      const top = y - grabOffset; // where the item should be drawn
      let layoutTop = item.getBoundingClientRect().top - shift; // where it sits without the transform
      const middleOf = (el) => layoutTop + el.offsetTop - item.offsetTop + el.offsetHeight / 2;
      let other;
      while ((other = adjacent(item, -1)) && top < middleOf(other)) layoutTop += swap(item, other, -1);
      while ((other = adjacent(item, 1)) && top + item.offsetHeight > middleOf(other)) layoutTop += swap(item, other, 1);
      shift = top - layoutTop;
      item.style.transform = `translateY(${shift}px)`;
    };

    const onMove = (ev) => {
      if (!dragging) {
        if (Math.abs(ev.clientY - startY) < DRAG_THRESHOLD) return;
        dragging = true;
        sorting = true;
        grabOffset = startY - item.getBoundingClientRect().top;
        item.classList.add('dragging');
        document.body.classList.add('sorting');
      }
      if (scroller) {
        const r = scroller.getBoundingClientRect();
        if (ev.clientY < r.top + EDGE_SCROLL_ZONE) scroller.scrollTop -= EDGE_SCROLL_STEP;
        else if (ev.clientY > r.bottom - EDGE_SCROLL_ZONE) scroller.scrollTop += EDGE_SCROLL_STEP;
      }
      follow(ev.clientY);
    };

    const finish = () => {
      item.classList.remove('dragging');
      document.body.classList.remove('sorting');
      const after = order();
      endSorting(onDrop, after.join('\n') !== before ? after : null);
    };

    const onEnd = () => {
      handle.removeEventListener('pointermove', onMove);
      handle.removeEventListener('pointerup', onEnd);
      handle.removeEventListener('pointercancel', onEnd);
      if (!dragging) return;
      item.style.transform = '';
      // Glide into the slot before onDrop, which typically rebuilds the list
      if (reducedMotion.matches || !shift) return finish();
      const settle = item.animate([{ transform: `translateY(${shift}px)` }, { transform: 'none' }], {
        duration: SLIDE_MS,
        easing: 'ease-out',
      });
      settle.finished.then(finish, finish);
    };

    handle.addEventListener('pointermove', onMove);
    handle.addEventListener('pointerup', onEnd);
    handle.addEventListener('pointercancel', onEnd);
  });

  handle.addEventListener('keydown', (e) => {
    const step = { ArrowUp: -1, ArrowDown: 1 }[e.key];
    if (!step) return;
    e.preventDefault();
    if (sorting && keyboardMove?.handle !== handle) return; // another drag or keyboard move is in progress
    const other = adjacent(item, step);
    if (!other) return;
    const itemTop = item.getBoundingClientRect().top;
    for (const animation of item.getAnimations()) animation.cancel();
    swap(item, other, step);
    slideFrom(item, itemTop);
    // Report once the slides are done (held keys repeat, so restart the wait on each step)
    sorting = true;
    clearTimeout(keyboardMove?.timer);
    keyboardMove = {
      handle,
      timer: setTimeout(
        () => {
          keyboardMove = null;
          endSorting(onDrop, order());
        },
        reducedMotion.matches ? 0 : SLIDE_MS,
      ),
    };
  });
}
