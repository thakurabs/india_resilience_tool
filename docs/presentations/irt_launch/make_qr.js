// Build the styled launch QR code (assets/logos/qr_irt_fancy.svg).
//
// Encodes https://irt.resilience.org.in at error-correction level H (30 %), so the
// IRT emblem in the centre (about 8 % of the area) leaves it readable. Data modules
// are drawn as dots coloured along a diagonal gradient taken from the IRT emblem
// (sun yellow/orange -> green -> sea blue); the three finder patterns are rounded
// navy squares with a solid navy core (an accent inside the core breaks scanning). The emblem is embedded as a data URI.
//
// Needs the npm `qrcode` package (not a repo dependency). Run from any folder
// where it is installed, e.g.:
//   node docs/presentations/irt_launch/make_qr.js
// with NODE_PATH pointing at that node_modules if needed.

const fs = require('fs');
const path = require('path');
const QRCode = require('qrcode');

const HERE = __dirname;
const URL = 'https://irt.resilience.org.in';
const OUT = path.join(HERE, 'assets', 'logos', 'qr_irt_fancy.svg');
const ICON = path.join(HERE, 'assets', 'logos', 'irt_icon.png');

const qr = QRCode.create(URL, { errorCorrectionLevel: 'H' });
const n = qr.modules.size;
const at = (r, c) => qr.modules.get(r, c);
const cell = 10;
const quiet = 4;                       // standard 4-module quiet zone
const size = (n + 2 * quiet) * cell;

// Centre clearing for the emblem: a disc of radius ~ 0.17 n modules.
const cx = n / 2, cy = n / 2, rClear = n * 0.15;
const inFinder = (r, c) =>
  (r < 7 && c < 7) || (r < 7 && c >= n - 7) || (r >= n - 7 && c < 7);
const inClear = (r, c) => Math.hypot(r + 0.5 - cy, c + 0.5 - cx) < rClear + 0.6;

let dots = '';
for (let r = 0; r < n; r++) {
  for (let c = 0; c < n; c++) {
    if (!at(r, c) || inFinder(r, c) || inClear(r, c)) continue;
    const x = (c + quiet + 0.5) * cell, y = (r + quiet + 0.5) * cell;
    dots += `<rect x="${x - cell * 0.47}" y="${y - cell * 0.47}" width="${cell * 0.94}" height="${cell * 0.94}" rx="${cell * 0.32}"/>`;
  }
}

const finder = (r0, c0) => {
  const x = (c0 + quiet) * cell, y = (r0 + quiet) * cell;
  return `<rect x="${x + cell * 0.5}" y="${y + cell * 0.5}" width="${cell * 6}" height="${cell * 6}" rx="${cell * 1.8}" fill="none" stroke="#14283A" stroke-width="${cell}"/>` +
         `<rect x="${x + cell * 2}" y="${y + cell * 2}" width="${cell * 3}" height="${cell * 3}" rx="${cell * 0.9}" fill="#14283A"/>`;
};

const icon = fs.readFileSync(ICON).toString('base64');
const iconW = rClear * 2 * cell * 0.82;
const iconH = iconW * 482 / 468;
const ix = (cx + quiet) * cell - iconW / 2, iy = (cy + quiet) * cell - iconH / 2;

const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${size} ${size}" width="${size}" height="${size}">
<defs><linearGradient id="g" gradientUnits="userSpaceOnUse" x1="0" y1="0" x2="${size}" y2="${size}">
<stop offset="0" stop-color="#B34700"/><stop offset="0.3" stop-color="#C0392B"/>
<stop offset="0.6" stop-color="#14705E"/><stop offset="1" stop-color="#0A4F8A"/></linearGradient></defs>
<g fill="url(#g)">${dots}</g>
${finder(0, 0)}${finder(0, n - 7)}${finder(n - 7, 0)}
<circle cx="${(cx + quiet) * cell}" cy="${(cy + quiet) * cell}" r="${rClear * cell}" fill="#FFFFFF"/>
<image href="data:image/png;base64,${icon}" x="${ix}" y="${iy}" width="${iconW}" height="${iconH}"/>
</svg>`;
fs.writeFileSync(OUT, svg);
console.log(`QR version ${qr.version}, ${n}x${n} modules, EC H -> ${OUT}`);
