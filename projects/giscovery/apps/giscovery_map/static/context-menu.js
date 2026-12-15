// A context menu for list rows. Opens on right click, the context-menu key / Shift+F10, and a touch long press.
// Both the keys and touch are handled here rather than left to the browser's contextmenu event: macOS has no
// context-menu key behaviour for Shift+F10, and iOS Safari fires no contextmenu event for a long press.
// Items: { label, icon (inline SVG), disabled, checked, action } or the string 'separator'. Items with a boolean
// `checked` are radio items (one choice out of the menu, e.g. the theme).

const LONG_PRESS_MS = 500;
const LONG_PRESS_TOLERANCE = 8; // px a finger may drift before the press stops counting as a long press
const KEYBOARD_GAP_MS = 800; // a contextmenu without a pointer press this recently came from the keyboard
const TOUCH_GAP_MS = 2000; // a contextmenu this soon after a touch press is the browser's own long press
const VIEWPORT_MARGIN = 8;

export class ContextMenu {
  constructor() {
    this.el = document.createElement('div');
    this.el.className = 'context-menu';
    this.el.setAttribute('role', 'menu');
    this.el.hidden = true;
    document.body.append(this.el);
    this.returnFocus = null;
    this.lastPress = { time: -Infinity, type: '' };
    // Set when our key handler opened the menu: the browser's own contextmenu for that key press is skipped
    this.keyOpened = false;

    // Any press outside closes the menu; capture phase so it also runs for the map canvas
    document.addEventListener(
      'pointerdown',
      (e) => {
        this.lastPress = { time: performance.now(), type: e.pointerType };
        this.keyOpened = false;
        if (!this.el.hidden && !this.el.contains(e.target)) this.close(false);
      },
      true,
    );
    window.addEventListener('resize', () => this.close(false));
    document.addEventListener('scroll', (e) => !this.el.contains(e.target) && this.close(false), true);
    this.el.addEventListener('keydown', (e) => this.onKeydown(e));
  }

  get buttons() {
    return [...this.el.querySelectorAll('button:not(:disabled)')];
  }

  open(items, x, y, returnFocus) {
    this.el.replaceChildren();
    for (const item of items) {
      if (item === 'separator') {
        const hr = document.createElement('div');
        hr.className = 'context-menu-separator';
        hr.setAttribute('role', 'separator');
        this.el.append(hr);
        continue;
      }
      const button = document.createElement('button');
      button.type = 'button';
      if (typeof item.checked === 'boolean') {
        button.setAttribute('role', 'menuitemradio');
        button.setAttribute('aria-checked', String(item.checked));
      } else {
        button.setAttribute('role', 'menuitem');
      }
      button.disabled = Boolean(item.disabled);
      button.innerHTML = item.icon || '';
      button.append(document.createTextNode(item.label));
      button.addEventListener('click', () => {
        this.close(false);
        item.action();
      });
      this.el.append(button);
    }
    this.returnFocus = returnFocus;
    this.el.hidden = false;
    // Keep the whole menu on screen
    const { width, height } = this.el.getBoundingClientRect();
    this.el.style.left = `${Math.max(VIEWPORT_MARGIN, Math.min(x, window.innerWidth - width - VIEWPORT_MARGIN))}px`;
    this.el.style.top = `${Math.max(VIEWPORT_MARGIN, Math.min(y, window.innerHeight - height - VIEWPORT_MARGIN))}px`;
    (this.el.querySelector('[aria-checked="true"]:not(:disabled)') || this.buttons[0])?.focus();
  }

  close(restoreFocus = true) {
    if (this.el.hidden) return;
    this.el.hidden = true;
    if (restoreFocus) this.returnFocus?.focus();
    this.returnFocus = null;
  }

  onKeydown(e) {
    const buttons = this.buttons;
    const index = buttons.indexOf(document.activeElement);
    const move = { ArrowDown: index + 1, ArrowUp: index - 1, Home: 0, End: buttons.length - 1 }[e.key];
    if (move !== undefined && buttons.length) {
      e.preventDefault();
      buttons[(move + buttons.length) % buttons.length].focus();
    } else if (e.key === 'Escape') {
      e.preventDefault();
      this.close();
    } else if (e.key === 'Tab') {
      this.close(false);
    }
  }

  /** Open the menu for `target`; getItems() is called on every open so the items reflect the current state. */
  bind(target, getItems) {
    let timer = 0;
    let start = null;
    let suppressClick = false;
    const focusTarget = () => (target.contains(document.activeElement) ? document.activeElement : target.querySelector('input, button'));
    const cancel = () => {
      clearTimeout(timer);
      timer = 0;
    };

    const openFromKeyboard = () => {
      const r = target.getBoundingClientRect();
      this.open(getItems(), r.left + 24, r.bottom, focusTarget());
    };

    target.addEventListener('keydown', (e) => {
      if (e.key !== 'ContextMenu' && !(e.shiftKey && e.key === 'F10')) return;
      e.preventDefault();
      this.keyOpened = true;
      openFromKeyboard();
    });

    target.addEventListener('contextmenu', (e) => {
      e.preventDefault();
      if (this.keyOpened) {
        this.keyOpened = false; // already opened by the keydown handler
        return;
      }
      const elapsed = performance.now() - this.lastPress.time;
      if (this.lastPress.type === 'touch' && elapsed < TOUCH_GAP_MS) {
        // Android: the browser's long press; open now unless our own timer already did
        if (!timer && !this.el.hidden) return;
        cancel();
        suppressClick = true;
        this.open(getItems(), e.clientX, e.clientY, null);
        return;
      }
      if (elapsed > KEYBOARD_GAP_MS) openFromKeyboard();
      else this.open(getItems(), e.clientX, e.clientY, focusTarget());
    });

    target.addEventListener('pointerdown', (e) => {
      suppressClick = false;
      if (e.pointerType !== 'touch' || e.target.closest('.drag-handle')) return;
      start = { x: e.clientX, y: e.clientY };
      cancel();
      timer = setTimeout(() => {
        timer = 0;
        suppressClick = true;
        this.open(getItems(), start.x, start.y, null);
      }, LONG_PRESS_MS);
    });
    target.addEventListener('pointermove', (e) => {
      if (timer && Math.hypot(e.clientX - start.x, e.clientY - start.y) > LONG_PRESS_TOLERANCE) cancel();
    });
    target.addEventListener('pointerup', cancel);
    target.addEventListener('pointercancel', cancel);
    // The click that ends a long press must not also toggle the row's checkbox
    target.addEventListener(
      'click',
      (e) => {
        if (!suppressClick) return;
        suppressClick = false;
        e.preventDefault();
        e.stopPropagation();
      },
      true,
    );
  }
}
