// Evidence photos in the "Cập nhật HĐKP" modal (shared by the IA and 5S pages).
// Nothing is uploaded or deleted until the user saves the modal.
const HdkpEvidence = (() => {
  const MAX_FILES = 10;
  const MAX_BYTES = 8 * 1024 * 1024;
  const TYPES = ['image/jpeg', 'image/png', 'image/webp', 'image/gif'];

  let kept = [];      // URLs already stored on the server
  let added = [];     // {file, preview} waiting to be uploaded
  let dirty = false;

  const el = id => document.getElementById('cap-evidence-' + id);

  function showError(message) {
    el('error').textContent = message;
    el('error').classList.toggle('hidden', !message);
  }

  function tile(src, label, onRemove) {
    const box = document.createElement('div');
    box.className = 'relative aspect-square';

    const link = document.createElement('a');
    link.href = src;
    link.target = '_blank';
    link.rel = 'noopener';
    link.className = 'block w-full h-full rounded-lg overflow-hidden bg-surface-container hover:opacity-80 transition-opacity';
    const img = document.createElement('img');
    img.src = src;
    img.alt = label;
    img.className = 'w-full h-full object-cover';
    link.appendChild(img);

    const remove = document.createElement('button');
    remove.type = 'button';
    remove.title = 'Bỏ ảnh này';
    remove.setAttribute('aria-label', 'Bỏ ' + label.toLowerCase());
    remove.className = 'material-symbols-outlined absolute top-1 right-1 w-6 h-6 flex items-center justify-center bg-error text-white text-[16px] shadow';
    remove.style.borderRadius = '50%';
    remove.textContent = 'close';
    remove.addEventListener('click', () => {
      dirty = true;
      onRemove();
      showError('');
      render();
    });

    box.append(link, remove);
    return box;
  }

  function render() {
    const total = kept.length + added.length;
    const grid = el('grid');
    grid.innerHTML = '';
    kept.forEach((url, i) => grid.appendChild(
      tile(url, `Ảnh minh chứng ${i + 1}`, () => { kept = kept.filter(u => u !== url); })
    ));
    added.forEach((item, i) => grid.appendChild(
      tile(item.preview, `Ảnh minh chứng ${kept.length + i + 1}`, () => {
        URL.revokeObjectURL(item.preview);
        added = added.filter(a => a !== item);
      })
    ));
    grid.classList.toggle('hidden', total === 0);
    el('add').classList.toggle('hidden', total >= MAX_FILES);
    el('count').textContent = total ? `${total}/${MAX_FILES} ảnh` : '';
  }

  function open(urls) {
    added.forEach(item => URL.revokeObjectURL(item.preview));
    kept = Array.isArray(urls) ? [...urls] : [];
    added = [];
    dirty = false;
    showError('');
    render();
  }

  function addFiles(files) {
    const errors = [];
    for (const file of files) {
      if (!TYPES.includes(file.type)) {
        errors.push(`${file.name}: chỉ nhận ảnh JPG, PNG, WEBP, GIF.`);
      } else if (file.size > MAX_BYTES) {
        errors.push(`${file.name}: ảnh lớn hơn 8 MB.`);
      } else if (kept.length + added.length >= MAX_FILES) {
        errors.push(`Chỉ lưu được tối đa ${MAX_FILES} ảnh, các ảnh còn lại bị bỏ qua.`);
        break;
      } else {
        added.push({file, preview: URL.createObjectURL(file)});
        dirty = true;
      }
    }
    showError(errors.join(' '));
    render();
  }

  // Sends the photo changes, if any. Throws with a Vietnamese message on failure.
  async function save(url) {
    if (!dirty) return;
    const form = new FormData();
    form.append('keep_images', JSON.stringify(kept));
    added.forEach(item => form.append('images', item.file, item.file.name));
    const response = await fetch(url, {method: 'POST', body: form});
    if (!response.ok) {
      const data = await response.json().catch(() => ({}));
      const detail = typeof data.detail === 'string' ? data.detail : 'Không thể lưu ảnh minh chứng.';
      throw new Error(`${detail} Nội dung HĐKP đã được lưu, vui lòng thử lại phần ảnh.`);
    }
    dirty = false;
  }

  el('input').addEventListener('change', event => {
    addFiles([...event.target.files]);
    event.target.value = '';   // allow picking the same file again
  });

  return {open, save};
})();
