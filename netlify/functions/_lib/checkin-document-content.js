'use strict';
const crypto = require('crypto');
const MAX_DOCUMENT_BYTES = 20_000_000;

// Walk JPEG markers, rather than assuming EOI is at the physical end of the
// file. Phone cameras may append motion-photo or vendor metadata after EOI.
// Segment lengths keep thumbnail EOI bytes inside EXIF from ending the image.
function inspectJpeg(bytes) {
  if (!Buffer.isBuffer(bytes) || bytes.length < 16 || bytes[0] !== 0xff || bytes[1] !== 0xd8) return null;
  let offset = 2, frame = false, scan = false, entropyBytes = 0;
  while (offset < bytes.length) {
    if (bytes[offset++] !== 0xff) return null;
    while (offset < bytes.length && bytes[offset] === 0xff) offset++;
    if (offset >= bytes.length) return null;
    const marker = bytes[offset++];
    if (marker === 0xd9) return frame && scan && entropyBytes > 0 ? {endOffset: offset, trailingBytes: bytes.length - offset} : null;
    if (marker === 0x00 || marker === 0xd8 || (marker >= 0xd0 && marker <= 0xd7)) return null;
    if (marker === 0x01) continue;
    if (offset + 2 > bytes.length) return null;
    const length = bytes.readUInt16BE(offset), end = offset + length;
    if (length < 2 || end > bytes.length) return null;
    if ([0xc0, 0xc1, 0xc2, 0xc3, 0xc5, 0xc6, 0xc7, 0xc9, 0xca, 0xcb, 0xcd, 0xce, 0xcf].includes(marker)) {
      if (length < 11 || bytes.readUInt16BE(offset + 3) < 1 || bytes.readUInt16BE(offset + 5) < 1
          || !bytes[offset + 7] || length !== 8 + 3 * bytes[offset + 7]) return null;
      frame = true;
    }
    if (marker !== 0xda) {offset = end; continue;}
    if (!frame || length < 8 || !bytes[offset + 2] || length !== 6 + 2 * bytes[offset + 2]) return null;
    scan = true; offset = end;
    while (offset < bytes.length) {
      if (bytes[offset] !== 0xff) {entropyBytes++; offset++; continue;}
      const start = offset++;
      while (offset < bytes.length && bytes[offset] === 0xff) offset++;
      if (offset >= bytes.length) return null;
      if (bytes[offset] === 0x00) {entropyBytes++; offset++; continue;}
      if (bytes[offset] >= 0xd0 && bytes[offset] <= 0xd7) {offset++; continue;}
      offset = start; break;
    }
  }
  return null;
}

function detectDocumentMime(bytes) {
  if (!Buffer.isBuffer(bytes) || bytes.length < 16) return '';
  if (bytes.subarray(0, 5).toString() === '%PDF-' && bytes.subarray(-1024).includes(Buffer.from('%%EOF'))) return 'application/pdf';
  if (inspectJpeg(bytes)) return 'image/jpeg';
  if (bytes.length >= 45 && bytes.subarray(0, 8).equals(Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]))
      && bytes.subarray(12, 16).toString() === 'IHDR' && bytes.readUInt32BE(16) > 0 && bytes.readUInt32BE(20) > 0
      && bytes.subarray(-8, -4).toString() === 'IEND') return 'image/png';
  if (/^GIF8[79]a$/.test(bytes.subarray(0, 6).toString()) && bytes.readUInt16LE(6) > 0 && bytes.readUInt16LE(8) > 0 && bytes.at(-1) === 0x3b) return 'image/gif';
  if (bytes.length >= 20 && bytes.subarray(0, 4).toString() === 'RIFF' && bytes.subarray(8, 12).toString() === 'WEBP'
      && bytes.readUInt32LE(4) + 8 === bytes.length && ['VP8 ', 'VP8L', 'VP8X'].includes(bytes.subarray(12, 16).toString())) return 'image/webp';
  if (bytes.length >= 32 && bytes.subarray(4, 8).toString() === 'ftyp') {
    const end = bytes.readUInt32BE(0);
    const brands = [bytes.subarray(8, 12).toString()];
    for (let index = 16; index + 4 <= Math.min(end, bytes.length, 128); index += 4) brands.push(bytes.subarray(index, index + 4).toString());
    if (end >= 16 && end <= bytes.length - 8 && brands.some(brand => ['heic', 'heix', 'hevc', 'hevx', 'heim', 'heis', 'mif1', 'msf1'].includes(brand))) return 'image/heif';
  }
  return '';
}

function verifyDocumentBytes(bytes, descriptor) {
  const actualSize = bytes?.length || 0;
  if (!actualSize || actualSize > MAX_DOCUMENT_BYTES || actualSize !== Number(descriptor?.size_bytes)) return {ok: false, reason: 'size_mismatch'};
  const detected = detectDocumentMime(bytes);
  const expected = String(descriptor?.mime_type || '').toLowerCase().replace('image/jpg', 'image/jpeg').replace('image/heic', 'image/heif');
  if (!detected || detected !== expected) return {ok: false, reason: 'invalid_file_content'};
  return {ok: true, sha256: crypto.createHash('sha256').update(bytes).digest('hex')};
}

async function readDocumentBytes(storage, descriptor, {timeoutMs = 8000, signal} = {}) {
  const controller = new AbortController();
  const onAbort = () => controller.abort();
  signal?.addEventListener('abort', onAbort, {once: true});
  if (signal?.aborted) controller.abort();
  let timer;
  try {
    return await Promise.race([
      (async () => {
        const download = storage.download(descriptor.storage_path, {}, {signal: controller.signal});
        const result = await (typeof download.asStream === 'function' ? download.asStream() : download);
        if (result.error || !result.data) throw Error('missing_document');
        if (typeof result.data.getReader === 'function') {
          const reader = result.data.getReader(); const chunks = []; let size = 0;
          try {
            while (true) {
              const {done, value} = await reader.read();
              if (done) break;
              size += value.length;
              if (size > MAX_DOCUMENT_BYTES || size > Number(descriptor.size_bytes)) {controller.abort(); throw Error('size_mismatch');}
              chunks.push(Buffer.from(value));
            }
            return Buffer.concat(chunks);
          } catch (error) {await reader.cancel().catch(() => {}); throw error;}
        }
        // Compatibility for older storage clients; the bucket itself has a
        // 20 MB limit and declared/actual lengths are checked again below.
        if (Buffer.isBuffer(result.data)) {
          if (result.data.length > MAX_DOCUMENT_BYTES) throw Error('size_mismatch');
          return result.data;
        }
        if (!Number.isFinite(result.data.size) || result.data.size > MAX_DOCUMENT_BYTES) throw Error('size_mismatch');
        return Buffer.from(await result.data.arrayBuffer());
      })(),
      new Promise((_, reject) => {timer = setTimeout(() => {controller.abort(); reject(Error('document_timeout'));}, timeoutMs);}),
    ]);
  } finally {clearTimeout(timer); signal?.removeEventListener('abort', onAbort);}
}

function duplicateGuestHash(entries) {
  const hashes = new Map();
  for (const entry of entries) {
    if (entry.guest_scope === 'tourist_tax' || !entry.content_sha256) continue;
    const index = Number(entry.guest_index || 0);
    if (hashes.has(entry.content_sha256) && hashes.get(entry.content_sha256) !== index) return true;
    hashes.set(entry.content_sha256, index);
  }
  return false;
}

module.exports = {MAX_DOCUMENT_BYTES, inspectJpeg, detectDocumentMime, verifyDocumentBytes, readDocumentBytes, duplicateGuestHash};
