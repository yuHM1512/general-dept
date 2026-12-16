// Dùng chung cho module /customer: gọi API và chọn / chụp / nén ảnh.
const Customer = (() => {
  const MAX_SIDE = 1920;

  async function request(url, options) {
    let response;
    try {
      response = await fetch(url, options);
    } catch {
      throw new Error('Không kết nối được máy chủ. Kiểm tra mạng rồi thử lại. / Cannot reach the server. Check your connection and try again.');
    }
    if (response.status === 401) {
      location.href = '/login?next=' + encodeURIComponent(location.pathname + location.search);
      throw new Error('Phiên đăng nhập đã hết hạn.');
    }
    const body = await response.json().catch(() => null);
    if (!response.ok) {
      throw new Error(typeof body?.detail === 'string' ? body.detail : 'Có lỗi xảy ra, vui lòng thử lại. / Something went wrong, please try again.');
    }
    return body;
  }

  // Ảnh điện thoại thường 5-12 MB: thu nhỏ trước khi gửi qua wifi xưởng.
  async function shrink(file) {
    if (file.type === 'image/gif') return file;
    const url = URL.createObjectURL(file);
    try {
      const img = new Image();
      img.src = url;
      await img.decode();
      const scale = Math.min(1, MAX_SIDE / Math.max(img.naturalWidth, img.naturalHeight));
      if (scale === 1 && file.size < 1024 * 1024) return file;
      const canvas = document.createElement('canvas');
      canvas.width = Math.round(img.naturalWidth * scale);
      canvas.height = Math.round(img.naturalHeight * scale);
      const ctx = canvas.getContext('2d');
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, canvas.width, canvas.height);
      ctx.drawImage(img, 0, 0, canvas.width, canvas.height);
      const blob = await new Promise(resolve => canvas.toBlob(resolve, 'image/jpeg', 0.85));
      return blob ? new File([blob], file.name.replace(/\.\w+$/, '') + '.jpg', { type: 'image/jpeg' }) : file;
    } catch {
      return file;         // trình duyệt không đọc được -> để máy chủ báo lỗi định dạng
    } finally {
      URL.revokeObjectURL(url);
    }
  }

  // root chứa: input[type=file] (một hoặc nhiều), [data-grid], [data-error], [data-add]
  function imagePicker(root, max) {
    const grid = root.querySelector('[data-grid]');
    const error = root.querySelector('[data-error]');
    const add = root.querySelector('[data-add]');
    let kept = [];
    let added = [];        // {file, preview}
    let pending = Promise.resolve();

    function tile(src, onRemove) {
      const box = document.createElement('div');
      box.className = 'relative aspect-square';
      const img = document.createElement('img');
      img.src = src;
      img.alt = 'Ảnh đính kèm / Attached photo';
      img.className = 'w-full h-full object-cover rounded-xl bg-surface-high';
      const remove = document.createElement('button');
      remove.type = 'button';
      remove.setAttribute('aria-label', 'Bỏ ảnh này / Remove photo');
      remove.className = 'material-symbols-outlined absolute top-1 right-1 w-8 h-8 bg-primary text-white text-[18px]';
      remove.style.borderRadius = '50%';
      remove.textContent = 'close';
      remove.addEventListener('click', () => { onRemove(); error.textContent = ''; render(); });
      box.append(img, remove);
      return box;
    }

    function render() {
      grid.replaceChildren(
        ...kept.map(url => tile(url, () => { kept = kept.filter(u => u !== url); })),
        ...added.map(item => tile(item.preview, () => {
          URL.revokeObjectURL(item.preview);
          added = added.filter(a => a !== item);
        })),
      );
      const total = kept.length + added.length;
      grid.classList.toggle('hidden', total === 0);
      add.classList.toggle('hidden', total >= max);
    }

    async function take(files) {
      error.textContent = '';
      for (const file of files) {
        if (kept.length + added.length >= max) {
          error.textContent = `Chỉ đính kèm tối đa ${max} ảnh. / Maximum ${max} photos.`;
          break;
        }
        const small = await shrink(file);
        added.push({ file: small, preview: URL.createObjectURL(small) });
        render();
      }
    }

    root.querySelectorAll('input[type=file]').forEach(input => input.addEventListener('change', () => {
      const files = [...input.files];
      input.value = '';    // cho phép chọn lại đúng ảnh vừa bỏ
      pending = pending.then(() => take(files));
    }));

    return {
      reset(urls = []) {
        added.forEach(item => URL.revokeObjectURL(item.preview));
        added = [];
        kept = [...urls];
        error.textContent = '';
        render();
      },
      // Chờ nén xong rồi mới đưa ảnh vào form gửi đi.
      async appendTo(formData) {
        await pending;
        added.forEach(item => formData.append('images', item.file));
      },
      kept: () => kept,
    };
  }

  // Bỏ dấu để gõ "to may 10" vẫn ra "Tổ May 10".
  const plain = text => text.normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/đ/gi, 'd').toLowerCase();

  // Nhãn song ngữ "Việt / English"; không có en thì chỉ hiện tiếng Việt.
  function setText(node, { label, en }) {
    node.replaceChildren(label);
    if (!en) return;
    const span = document.createElement('span');
    span.lang = 'en';
    span.className = 'en';
    span.textContent = ` / ${en}`;
    node.append(span);
  }

  // Dropdown có ô tìm kiếm. root: <div data-combo aria-labelledby="..."></div>
  function combobox(root, { placeholder = 'Chọn', onChange = () => {} } = {}) {
    let options = [];      // {value, label, en?}
    let value = '';
    let shown = [];
    let active = -1;

    root.classList.add('relative');
    root.innerHTML = `
      <button type="button" class="combo-button" aria-haspopup="listbox" aria-expanded="false">
        <span data-text class="min-w-0"></span>
        <span class="material-symbols-outlined" aria-hidden="true">expand_more</span>
      </button>
      <div data-backdrop hidden class="combo-backdrop"></div>
      <div data-panel hidden tabindex="-1" class="combo-panel !outline-none">
        <div class="combo-head">
          <strong data-title class="font-headline text-lg text-primary"></strong>
          <button type="button" data-close class="material-symbols-outlined w-11 h-11 -mr-2 text-muted" aria-label="Đóng / Close">close</button>
        </div>
        <div class="relative">
          <span class="material-symbols-outlined absolute left-3 top-1/2 -translate-y-1/2 text-muted text-[20px]" aria-hidden="true">search</span>
          <input type="text" class="field !pl-10" enterkeyhint="search" placeholder="Tìm kiếm / Search" aria-label="Tìm kiếm / Search" role="combobox" aria-expanded="true" autocomplete="off" />
        </div>
        <ul role="listbox"></ul>
        <p data-empty class="hidden px-3 py-2 text-muted">Không tìm thấy. / No results.</p>
      </div>`;
    const button = root.querySelector('button');
    const panel = root.querySelector('[data-panel]');
    const backdrop = root.querySelector('[data-backdrop]');
    const search = root.querySelector('input');
    const list = root.querySelector('ul');
    const id = 'combo-' + Math.random().toString(36).slice(2);
    list.id = id;
    search.setAttribute('aria-controls', id);
    const labelledby = root.getAttribute('aria-labelledby');
    if (labelledby) {
      root.querySelector('[data-text]').id = id + '-text';
      button.setAttribute('aria-labelledby', `${labelledby} ${id}-text`);
      list.setAttribute('aria-labelledby', labelledby);
    }

    function showValue() {
      const found = options.find(o => o.value === value);
      const text = root.querySelector('[data-text]');
      setText(text, found || { label: placeholder });
      text.classList.toggle('text-muted', !found);
    }

    function highlight(index) {
      active = index;
      [...list.children].forEach((li, i) => li.classList.toggle('bg-surface-high', i === active));
      const current = list.children[active];
      if (current) {
        search.setAttribute('aria-activedescendant', current.id);
        current.scrollIntoView({ block: 'nearest' });
      } else {
        search.removeAttribute('aria-activedescendant');
      }
    }

    function renderList() {
      const words = plain(search.value).split(/\s+/).filter(Boolean);
      shown = options.filter(o => words.every(w => plain(`${o.label} ${o.en || ''}`).includes(w)));
      list.replaceChildren(...shown.map((o, i) => {
        const li = document.createElement('li');
        li.id = `${id}-${i}`;
        li.setAttribute('role', 'option');
        li.setAttribute('aria-selected', o.value === value);
        li.className = 'hover:bg-surface-low' + (o.value === value ? ' font-semibold text-primary-container' : '');
        setText(li, o);
        li.addEventListener('click', () => choose(o));
        return li;
      }));
      root.querySelector('[data-empty]').classList.toggle('hidden', shown.length > 0);
      highlight(search.value ? 0 : shown.findIndex(o => o.value === value));
    }

    function open() {
      search.value = '';
      const title = document.getElementById(labelledby)?.cloneNode(true);
      title?.querySelectorAll('[aria-hidden]').forEach(node => node.remove());   // số thứ tự, dấu *
      root.querySelector('[data-title]').textContent = title?.textContent.trim() || '';
      panel.hidden = backdrop.hidden = false;
      button.setAttribute('aria-expanded', 'true');
      renderList();
      // Màn hình cảm ứng: không tự bật bàn phím, để thấy được danh sách.
      (matchMedia('(pointer: coarse)').matches ? panel : search).focus({ preventScroll: true });
      if (getComputedStyle(panel).position !== 'fixed') panel.scrollIntoView({ block: 'nearest' });
    }

    function close() {
      panel.hidden = backdrop.hidden = true;
      button.setAttribute('aria-expanded', 'false');
    }

    function choose(option) {
      const changed = option.value !== value;
      value = option.value;
      showValue();
      close();
      button.focus({ preventScroll: true });
      if (changed) onChange(value);
    }

    button.addEventListener('click', () => panel.hidden ? open() : close());
    [backdrop, root.querySelector('[data-close]')].forEach(node => node.addEventListener('click', () => { close(); button.focus({ preventScroll: true }); }));
    search.addEventListener('input', renderList);
    search.addEventListener('keydown', event => {
      if (event.key === 'ArrowDown') highlight(Math.min(active + 1, shown.length - 1));
      else if (event.key === 'ArrowUp') highlight(Math.max(active - 1, 0));
      else if (event.key === 'Enter') { if (shown[active]) choose(shown[active]); }
      else if (event.key === 'Escape') { close(); button.focus(); }
      else return;
      event.preventDefault();
    });
    document.addEventListener('pointerdown', event => { if (!root.contains(event.target)) close(); });
    root.addEventListener('focusout', event => { if (event.relatedTarget && !root.contains(event.relatedTarget)) close(); });

    showValue();
    return {
      get value() { return value; },
      // Giữ lựa chọn cũ nếu còn trong danh sách mới. Không gọi onChange.
      setOptions(next, text = placeholder) {
        options = next;
        placeholder = text;
        if (!options.some(o => o.value === value)) value = '';
        button.disabled = options.length === 0;
        showValue();
      },
      setValue(next) {
        value = options.some(o => o.value === next) ? next : '';
        showValue();
      },
    };
  }

  return { request, imagePicker, combobox };
})();
