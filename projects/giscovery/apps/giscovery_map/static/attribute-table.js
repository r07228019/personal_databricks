// Attribute table docked under the map: one layer at a time, height adjustable with the top drag bar,
// sortable columns, and virtual scrolling (only the rows in view are in the DOM, so layers with tens of
// thousands of features stay responsive). Selection is shared with the map through the callbacks.

const ROW_HEIGHT = 30; // px, must match .table-row in app.css
const OVERSCAN = 8; // rows rendered above and below the viewport
const INDEX_COLUMN_WIDTH = 64;
const MIN_COLUMN_WIDTH = 72;
const MAX_COLUMN_WIDTH = 320;
const WIDTH_SAMPLE_ROWS = 300;
const MIN_HEIGHT = 140;
const MIN_MAP_HEIGHT = 160; // the map keeps at least this much room above the table
const DEFAULT_HEIGHT = 300;
const KEY_RESIZE_STEP = 24;
const collator = new Intl.Collator('zh-Hant-TW', { numeric: true, sensitivity: 'base' });

const display = (value) => (value === null || value === undefined ? '' : typeof value === 'object' ? JSON.stringify(value) : String(value));
const isEmpty = (value) => value === null || value === undefined || value === '';

// Rough rendered width at the table font size: CJK and full-width characters are about twice as wide
function textWidth(text) {
  let width = 0;
  for (const ch of text) width += /[ᄀ-ᅟ⺀-꓏가-힣豈-﫿︰-﹏＀-｠￠-￦]/.test(ch) ? 13 : 7.2;
  return width;
}

function compareValues(a, b) {
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  return collator.compare(display(a), display(b));
}

export class AttributeTable {
  /**
   * @param {object} opts
   * @param {HTMLElement} opts.root            the #attribute-table section
   * @param {number} [opts.height]            saved height in px
   * @param {(layer) => HTMLElement} opts.swatch
   * @param {(layer, feature) => void} opts.onRowSelect
   * @param {(layer, featureId) => boolean} opts.isSelected
   * @param {(height) => void} opts.onHeightChange   called after a resize ends
   * @param {() => void} opts.onLayout         the panel opened, closed or changed height
   */
  constructor(opts) {
    Object.assign(this, opts);
    this.title = this.root.querySelector('.table-title');
    this.count = this.root.querySelector('.table-count');
    this.scroll = this.root.querySelector('.table-scroll');
    this.grid = this.root.querySelector('.table-grid');
    this.head = this.root.querySelector('.table-head');
    this.body = this.root.querySelector('.table-body');
    this.hint = this.root.querySelector('.table-hint');
    this.resizer = this.root.querySelector('.table-resizer');
    this.layer = null;
    this.features = [];
    this.columns = [];
    this.order = []; // feature indices in display order
    this.sort = null; // { key, dir: 1 | -1 }
    this.frame = 0;
    this.height = this.height || DEFAULT_HEIGHT;

    this.root.querySelector('.table-close').addEventListener('click', () => this.close());
    this.scroll.addEventListener('scroll', () => this.scheduleRender());
    this.body.addEventListener('click', (e) => {
      const row = e.target.closest('.table-row');
      if (row) this.onRowSelect(this.layer, this.features[Number(row.dataset.index)]);
    });
    this.bindResizer();
    window.addEventListener('resize', () => {
      if (!this.root.hidden) this.applyHeight(this.height);
    });
  }

  get isOpen() {
    return !this.root.hidden;
  }

  /** Show `layer`; data is its FeatureCollection, or null while loading. */
  open(layer, data, error) {
    if (this.layer?.id !== layer.id) {
      this.sort = null;
      this.scroll.scrollTop = 0;
      this.scroll.scrollLeft = 0;
    }
    this.layer = layer;
    this.title.replaceChildren(this.swatch(layer), document.createTextNode(layer.title));
    const wasHidden = this.root.hidden;
    this.root.hidden = false;
    if (wasHidden) this.applyHeight(this.height);
    this.setData(layer.id, data, error);
  }

  close() {
    if (this.root.hidden) return;
    this.root.hidden = true;
    this.layer = null;
    this.features = [];
    this.body.replaceChildren();
    this.onLayout();
  }

  /** New data (or a load error) for a layer; ignored unless that layer is the one shown. */
  setData(layerId, data, error) {
    if (this.layer?.id !== layerId) return;
    if (!data) {
      this.features = [];
      this.columns = [];
      this.order = [];
      this.count.textContent = '';
      this.showHint(error ? `無法載入：${error}` : '載入中…', Boolean(error));
      return;
    }
    this.features = data.features;
    this.columns = this.collectColumns();
    this.count.textContent = `${this.features.length.toLocaleString('zh-TW')} 筆`;
    if (!this.features.length) this.showHint('此圖層沒有圖徵');
    else if (!this.columns.length) this.showHint('此圖層沒有屬性欄位');
    else this.hint.hidden = true;
    this.grid.hidden = !this.columns.length;
    this.applySort();
    this.renderHead();
    this.layoutBody();
    this.render();
  }

  showHint(text, isError = false) {
    this.grid.hidden = true;
    this.hint.hidden = false;
    this.hint.textContent = text;
    this.hint.classList.toggle('error-text', isError);
  }

  /** Re-draw the visible rows, e.g. after the map selection changed. */
  refresh() {
    if (this.isOpen && this.features.length) this.render();
  }

  /** Scroll the row of `featureId` into view (keeps it if it is already visible). */
  reveal(featureId) {
    const index = this.features.findIndex((f) => f.id === featureId);
    if (index < 0) return;
    const pos = this.order.indexOf(index);
    const top = pos * ROW_HEIGHT;
    const view = this.scroll.clientHeight - this.head.offsetHeight;
    if (top < this.scroll.scrollTop || top + ROW_HEIGHT > this.scroll.scrollTop + view) {
      this.scroll.scrollTop = Math.max(0, top - view / 2);
    }
    this.render();
  }

  // Union of property keys in first-seen order (the server omits null and empty values per feature)
  collectColumns() {
    const keys = new Map();
    for (const f of this.features) {
      for (const key of Object.keys(f.properties || {})) if (!keys.has(key)) keys.set(key, textWidth(key) + 28);
    }
    for (const f of this.features.slice(0, WIDTH_SAMPLE_ROWS)) {
      for (const [key, value] of Object.entries(f.properties || {})) {
        keys.set(key, Math.max(keys.get(key), textWidth(display(value)) + 20));
      }
    }
    return [...keys].map(([key, width]) => ({
      key,
      width: Math.round(Math.min(MAX_COLUMN_WIDTH, Math.max(MIN_COLUMN_WIDTH, width))),
    }));
  }

  applySort() {
    this.order = this.features.map((_, i) => i);
    if (!this.sort) return;
    const { key, dir } = this.sort;
    const value = (i) => this.features[i].properties?.[key];
    this.order.sort((a, b) => {
      const va = value(a);
      const vb = value(b);
      // Empty values go last in both directions
      if (isEmpty(va) || isEmpty(vb)) return isEmpty(va) - isEmpty(vb) || a - b;
      return dir * compareValues(va, vb) || a - b;
    });
  }

  renderHead() {
    const template = `${INDEX_COLUMN_WIDTH}px ${this.columns.map((c) => `${c.width}px`).join(' ')}`;
    this.grid.style.setProperty('--columns', template);
    this.grid.style.width = `${INDEX_COLUMN_WIDTH + this.columns.reduce((sum, c) => sum + c.width, 0)}px`;
    this.grid.setAttribute('aria-rowcount', String(this.features.length + 1));
    this.head.replaceChildren();
    const index = document.createElement('div');
    index.className = 'table-cell index';
    index.setAttribute('role', 'columnheader');
    index.textContent = '#';
    this.head.append(index);
    for (const column of this.columns) {
      const cell = document.createElement('div');
      cell.className = 'table-cell';
      cell.setAttribute('role', 'columnheader');
      const sorted = this.sort?.key === column.key ? this.sort.dir : 0;
      cell.setAttribute('aria-sort', sorted > 0 ? 'ascending' : sorted < 0 ? 'descending' : 'none');
      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'table-sort';
      button.title = `依「${column.key}」排序`;
      button.textContent = column.key;
      const mark = document.createElement('span');
      mark.className = 'sort-mark';
      mark.textContent = sorted > 0 ? '▲' : sorted < 0 ? '▼' : '';
      button.append(mark);
      // Ascending, then descending, then back to the original order
      button.addEventListener('click', () => {
        if (this.sort?.key !== column.key) this.sort = { key: column.key, dir: 1 };
        else if (this.sort.dir === 1) this.sort.dir = -1;
        else this.sort = null;
        this.applySort();
        this.renderHead();
        this.render();
      });
      cell.append(button);
      this.head.append(cell);
    }
  }

  layoutBody() {
    this.body.style.height = `${this.features.length * ROW_HEIGHT}px`;
  }

  scheduleRender() {
    if (this.frame) return;
    this.frame = requestAnimationFrame(() => {
      this.frame = 0;
      this.render();
    });
  }

  render() {
    if (!this.layer || !this.columns.length) return;
    const top = Math.max(0, this.scroll.scrollTop - this.head.offsetHeight);
    const first = Math.max(0, Math.floor(top / ROW_HEIGHT) - OVERSCAN);
    const last = Math.min(this.order.length, Math.ceil((top + this.scroll.clientHeight) / ROW_HEIGHT) + OVERSCAN);
    const rows = [];
    for (let pos = first; pos < last; pos++) {
      const index = this.order[pos];
      const feature = this.features[index];
      const row = document.createElement('div');
      row.className = `table-row${this.isSelected(this.layer, feature.id) ? ' selected' : ''}`;
      row.setAttribute('role', 'row');
      row.setAttribute('aria-rowindex', String(pos + 2));
      row.dataset.index = String(index);
      row.style.top = `${pos * ROW_HEIGHT}px`;
      const num = document.createElement('div');
      num.className = 'table-cell index';
      num.setAttribute('role', 'cell');
      num.textContent = String(index + 1);
      row.append(num);
      for (const column of this.columns) {
        const value = feature.properties?.[column.key];
        const cell = document.createElement('div');
        cell.className = `table-cell${typeof value === 'number' ? ' number' : ''}`;
        cell.setAttribute('role', 'cell');
        cell.textContent = display(value);
        if (cell.textContent) cell.title = cell.textContent;
        row.append(cell);
      }
      rows.push(row);
    }
    this.body.replaceChildren(...rows);
  }

  // ---------- height ----------

  maxHeight() {
    return Math.max(MIN_HEIGHT, this.root.parentElement.clientHeight - MIN_MAP_HEIGHT);
  }

  applyHeight(height) {
    this.height = Math.round(Math.min(this.maxHeight(), Math.max(MIN_HEIGHT, height)));
    this.root.style.height = `${this.height}px`;
    this.resizer.setAttribute('aria-valuenow', String(this.height));
    this.onLayout();
    this.scheduleRender();
  }

  bindResizer() {
    this.resizer.setAttribute('aria-valuemin', String(MIN_HEIGHT));
    this.resizer.addEventListener('pointerdown', (e) => {
      if (e.button !== 0) return;
      e.preventDefault();
      this.resizer.setPointerCapture(e.pointerId);
      const startY = e.clientY;
      const startHeight = this.height;
      let frame = 0;
      let pending = startHeight;
      document.body.classList.add('resizing-table');
      const onMove = (ev) => {
        pending = startHeight - (ev.clientY - startY);
        if (frame) return;
        frame = requestAnimationFrame(() => {
          frame = 0;
          this.applyHeight(pending);
        });
      };
      const onEnd = () => {
        this.resizer.removeEventListener('pointermove', onMove);
        this.resizer.removeEventListener('pointerup', onEnd);
        this.resizer.removeEventListener('pointercancel', onEnd);
        cancelAnimationFrame(frame);
        this.applyHeight(pending);
        document.body.classList.remove('resizing-table');
        this.onHeightChange(this.height);
      };
      this.resizer.addEventListener('pointermove', onMove);
      this.resizer.addEventListener('pointerup', onEnd);
      this.resizer.addEventListener('pointercancel', onEnd);
    });
    this.resizer.addEventListener('keydown', (e) => {
      const step = { ArrowUp: KEY_RESIZE_STEP, ArrowDown: -KEY_RESIZE_STEP }[e.key];
      if (!step) return;
      e.preventDefault();
      this.applyHeight(this.height + step);
      this.onHeightChange(this.height);
    });
  }
}
