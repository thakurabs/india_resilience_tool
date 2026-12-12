// Builds the two printable Word documents for recording the tutorial voices (CHG-1131):
//   voice_reading_scripts.docx  - recording guide + teacher and learner reading scripts
//   voice_consent_form.docx     - consent to record and clone a voice for the tutorials
// Usage (needs the `docx` npm package):  node make_docs.js <out_dir>
const fs = require('fs');
const path = require('path');
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, WidthType, AlignmentType,
  BorderStyle, ShadingType, LevelFormat, PageBreak, Footer, PageNumber, TabStopType,
} = require('docx');

const OUT = process.argv[2] || __dirname;
const FONT = 'Arial';
const A4 = { width: 11906, height: 16838 };
const MARGIN = 1134; // 2 cm
const CONTENT_W = A4.width - 2 * MARGIN; // 9638 DXA
const ACCENT = '417D46'; // IRT green
const SOFT = 'EEF4EE';

const styles = {
  default: { document: { run: { font: FONT, size: 22 } } },
  paragraphStyles: [
    { id: 'Title', name: 'Title', basedOn: 'Normal', run: { font: FONT, size: 40, bold: true, color: '1F2A24' }, paragraph: { spacing: { before: 0, after: 120 }, keepNext: true } },
    { id: 'Heading1', name: 'Heading 1', basedOn: 'Normal', next: 'Normal', quickFormat: true, run: { font: FONT, size: 30, bold: true, color: ACCENT }, paragraph: { spacing: { before: 240, after: 120 }, keepNext: true, outlineLevel: 0 } },
    { id: 'Heading2', name: 'Heading 2', basedOn: 'Normal', next: 'Normal', quickFormat: true, run: { font: FONT, size: 24, bold: true, color: '1F2A24' }, paragraph: { spacing: { before: 220, after: 80 }, keepNext: true, outlineLevel: 1 } },
  ],
};
const numbering = {
  config: [
    { reference: 'bullets', levels: [{ level: 0, format: LevelFormat.BULLET, text: '•', alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 540, hanging: 270 } } } }] },
    { reference: 'steps', levels: [{ level: 0, format: LevelFormat.DECIMAL, text: '%1.', alignment: AlignmentType.LEFT, style: { paragraph: { indent: { left: 540, hanging: 360 } } } }] },
  ],
};

const p = (text, opts = {}) => new Paragraph({ spacing: { after: 100, line: 300 }, ...opts, children: Array.isArray(text) ? text : [new TextRun(text)] });
const h1 = (t) => new Paragraph({ style: 'Heading1', children: [new TextRun(t)] });
const h2 = (t) => new Paragraph({ style: 'Heading2', children: [new TextRun(t)] });
const bullet = (runs) => new Paragraph({ numbering: { reference: 'bullets', level: 0 }, spacing: { after: 60, line: 290 }, children: Array.isArray(runs) ? runs : [new TextRun(runs)] });
const step = (runs) => new Paragraph({ numbering: { reference: 'steps', level: 0 }, spacing: { after: 60, line: 290 }, children: Array.isArray(runs) ? runs : [new TextRun(runs)] });
const b = (t) => new TextRun({ text: t, bold: true });
const i = (t) => new TextRun({ text: t, italics: true });
const pageBreak = () => new Paragraph({ children: [new PageBreak()] });
const rule = () => new Paragraph({ spacing: { after: 160 }, border: { bottom: { style: BorderStyle.SINGLE, size: 6, color: 'BFC9C2', space: 1 } }, children: [] });

const footer = (label) => new Footer({
  children: [new Paragraph({
    tabStops: [{ type: TabStopType.RIGHT, position: CONTENT_W }],
    children: [
      new TextRun({ text: label, size: 16, color: '6B756F' }),
      new TextRun({ children: ['\tPage ', PageNumber.CURRENT, ' of ', PageNumber.TOTAL_PAGES], size: 16, color: '6B756F' }),
    ],
  })],
});

const cell = (children, w, shade) => new TableCell({
  width: { size: w, type: WidthType.DXA },
  shading: shade ? { fill: shade, type: ShadingType.CLEAR, color: 'auto' } : undefined,
  margins: { top: 100, bottom: 100, left: 140, right: 140 },
  borders: { top: { style: BorderStyle.SINGLE, size: 4, color: 'C9D3CC' }, bottom: { style: BorderStyle.SINGLE, size: 4, color: 'C9D3CC' }, left: { style: BorderStyle.SINGLE, size: 4, color: 'C9D3CC' }, right: { style: BorderStyle.SINGLE, size: 4, color: 'C9D3CC' } },
  children,
});

/**
 * One reading section: a shaded mood strip (number, mood, how to say it) above the
 * lines to read, printed large with space for the reader's own marks.
 */
function section(n, mood, how, lines) {
  const W = CONTENT_W;
  return [
    new Table({
      width: { size: W, type: WidthType.DXA },
      columnWidths: [W],
      rows: [
        new TableRow({ cantSplit: true, children: [cell([
          new Paragraph({ keepNext: true, keepLines: true, spacing: { after: 40 }, children: [new TextRun({ text: `${n}.  ${mood}`, bold: true, size: 24, color: ACCENT })] }),
          new Paragraph({ keepNext: true, keepLines: true, spacing: { after: 0 }, children: [new TextRun({ text: 'How to say it: ', bold: true, size: 20 }), new TextRun({ text: how, italics: true, size: 20 })] }),
        ], W, SOFT)] }),
        new TableRow({ cantSplit: true, children: [cell(lines.map((l) => new Paragraph({ spacing: { before: 60, after: 120, line: 360 }, children: [new TextRun({ text: l, size: 26 })] })), W)] }),
      ],
    }),
    new Paragraph({ spacing: { after: 160 }, children: [] }),
  ];
}

// ------------------------------------------------------------------ reading scripts
const TEACHER = [
  ['Warm welcome', 'Smiling and friendly, as if greeting a new student at the door.', [
    'Hello, and welcome to the India Resilience Tool. I’m really glad you’re here.',
    'In the next few minutes, I’ll show you how to find your way around, one step at a time. Don’t worry, it’s easier than it looks.',
  ]],
  ['Patient explaining', 'Calm, clear and unhurried. You are explaining something new, kindly.', [
    'Each district on the map is coloured by one measure. Right now, the measure is Hot Days.',
    'That’s the number of days in a year when the temperature reaches thirty degrees Celsius or more. Pale yellow means fewer hot days, and dark red means more.',
  ]],
  ['Reassuring', 'Gentle and kind. The listener is a little worried; put them at ease.', [
    'That’s a very good question, and lots of people ask it.',
    'If you ever lose your way, just click Reset, and you can start again. Nothing you do here can break anything.',
  ]],
  ['Encouraging', 'Brighter, with more energy. The listener has just got it right.', [
    'Yes, exactly! You’ve got it.',
    'Now let’s add these three districts to your analysis, Bengaluru Urban, Mysuru and Dharwad, and compare them side by side.',
  ]],
  ['Thoughtful', 'Slower and careful, giving the numbers time to sink in.', [
    'The baseline is the average for nineteen ninety to twenty ten.',
    'By the middle of the century, from twenty forty to twenty sixty, Dharwad may see about forty-nine more hot days each year. That’s a rise of around twenty-six percent.',
  ]],
  ['Wrapping up', 'Warm and satisfied, like the end of a good lesson.', [
    'And that’s all there is to it. Take your time, explore the map, and come back to these videos whenever you need them.',
    'Thank you for watching.',
  ]],
];
const LEARNER = [
  ['Friendly hello', 'Casual and upbeat, a little unsure, like opening a new app for the first time.', [
    'Hi! I’ve just opened the India Resilience Tool for the first time.',
    'There’s a map of India already on the screen, and I’m not sure where to start.',
  ]],
  ['Curious', 'Genuinely wondering. Let your voice rise at the end of each question.', [
    'So what do the colours actually show?',
    'And what does Business as usual, Mid-century mean? Is that the future, or today?',
  ]],
  ['Puzzled', 'A little confused, a bit slower, thinking out loud.', [
    'Hmm, wait. The baseline? I’m not sure I follow.',
    'Is that the same as the historical value, or something different?',
  ]],
  ['Surprised', 'Real surprise and interest, with energy.', [
    'Wow, it’s much darker now!',
    'Late century looks really different. I didn’t expect such a big change in Karnataka.',
  ]],
  ['The penny drops', 'Pleased, an “aha” moment.', [
    'Oh, I get it now! The rank compares a district with the others in its State.',
    'So Dharwad is sixteenth of thirty-one. That makes sense.',
  ]],
  ['Keen to go on', 'Eager and practical, ready for the next step.', [
    'Okay, that’s clearer. Can I compare all our sites at once?',
    'And can I save this, so I can come back to it tomorrow?',
  ]],
];

function speakerPart(role, who, rows) {
  return [
    h1(`${role} script`),
    p([b('Voice: '), new TextRun(who)]),
    p([b('Time: '), new TextRun('about 90 seconds to read, 2 to 3 minutes with pauses.')]),
    p([i('Read every section once, in order, pausing for two seconds between sections. Then record the whole script a second time.')], { spacing: { after: 200 } }),
    ...rows.flatMap(([mood, how, lines], k) => section(k + 1, mood, how, lines)),
  ];
}

const scripts = new Document({
  creator: 'India Resilience Tool',
  title: 'Voice recording scripts for the IRT video tutorials',
  styles, numbering,
  sections: [{
    properties: { page: { size: A4, margin: { top: MARGIN, bottom: MARGIN, left: MARGIN, right: MARGIN } } },
    footers: { default: footer('IRT video tutorials · Voice recording scripts · v1.1, December 2026') },
    children: [
      new Paragraph({ style: 'Title', children: [new TextRun('Voice recording scripts')] }),
      p([new TextRun({ text: 'India Resilience Tool video tutorials', size: 26, color: '4A5650' })], { spacing: { after: 240 } }),
      rule(),
      h1('Why we are recording'),
      p('Our video tutorials are a conversation between two voices: a patient teacher who explains the tool, and a curious learner who asks the questions a new user would ask. We will use your recording to create the voice of one of them. The software learns how your voice sounds and how you speak, so the way you read here, including the feeling in your voice, shapes how the videos will sound.'),
      p('The recording is short. There are six sections of two or three sentences each, and every section has its own mood.'),
      h1('Before you start'),
      bullet([b('Find a quiet, soft room. '), new TextRun('A small room with curtains, cushions, a bed or a wardrobe of clothes is best. Avoid bathrooms, kitchens, empty rooms and halls: they echo, and the software copies the echo into your voice.')]),
      bullet([b('Make it silent. '), new TextRun('Switch off fans, air conditioning and coolers, and anything that hums nearby, such as a fridge or an inverter. Close doors and windows. Sit facing into the room, not towards a bare wall.')]),
      bullet([b('Use your phone’s voice recorder app. '), new TextRun('Set it to the highest quality available, and turn off any noise reduction, voice isolation or enhance setting: processed sound makes a worse voice. Please don’t record through WhatsApp or another chat app: they reduce the quality.')]),
      bullet([b('Hold or place the phone 15 to 20 cm from your mouth, '), new TextRun('slightly to one side so your breath doesn’t hit the microphone. Keep the same distance throughout.')]),
      bullet([b('Switch the phone to airplane mode '), new TextRun('so no calls or notifications interrupt you, and keep a glass of water nearby.')]),
      bullet([b('Do a 10-second test first and listen back. '), new TextRun('Your loudest words should sound clean, not crackly. If they crackle, move the phone a little further away.')]),
      h1('While you record'),
      step([b('Start with 10 seconds of silence. '), new TextRun('Press record and stay quiet for ten seconds before you begin. This records the sound of the room on its own, which helps us check it.')]),
      step([b('Read exactly what is written. '), new TextRun('We use the written text to teach the software, so please don’t add or change words. Numbers are spelled out the way they should be spoken.')]),
      step([b('Act the mood, gently. '), new TextRun('Each section says how to say it. Speak naturally, as you would to a colleague sitting next to you, without exaggerating. The software copies your delivery, so a relaxed reading gives a relaxed voice.')]),
      step([b('Pause for about two seconds between sections. '), new TextRun('If you stumble, stop, pause, and read the whole sentence again, not just the word. We will edit out the mistakes.')]),
      step([b('Record the whole script twice. '), new TextRun('The second take is usually more relaxed.')]),
      step([b('Send us the original files, '), new TextRun('for example by email or a shared drive, named like teacher_take1 and teacher_take2, or learner_take1 and learner_take2.')]),
      p([i('Please also read and sign the consent form before you record. Thank you for lending us your voice!')], { spacing: { before: 200 } }),
      pageBreak(),
      ...speakerPart('Teacher', 'a warm, patient teacher who explains clearly and kindly.', TEACHER),
      pageBreak(),
      ...speakerPart('Learner', 'a curious, friendly person using the tool for the first time.', LEARNER),
    ],
  }],
});

// ------------------------------------------------------------------ consent form
const box = '☐';
const tick = (text) => new Paragraph({ spacing: { after: 90, line: 290 }, indent: { left: 400, hanging: 400 }, children: [new TextRun({ text: `${box}   `, size: 26 }), new TextRun(text)] });
const line = (label, w = CONTENT_W) => new Paragraph({
  spacing: { before: 260, after: 0 },
  tabStops: [{ type: TabStopType.RIGHT, position: w, leader: 'underscore' }],
  children: [new TextRun({ text: label, bold: true }), new TextRun('\t')],
});

const consent = new Document({
  creator: 'India Resilience Tool',
  title: 'Consent to record and use my voice',
  styles, numbering,
  sections: [{
    properties: { page: { size: A4, margin: { top: MARGIN, bottom: MARGIN, left: MARGIN, right: MARGIN } } },
    footers: { default: footer('IRT video tutorials · Voice consent form · v1.0, December 2026') },
    children: [
      new Paragraph({ style: 'Title', children: [new TextRun('Consent to record and use my voice')] }),
      p([new TextRun({ text: 'Narration for the India Resilience Tool video tutorials', size: 26, color: '4A5650' })], { spacing: { after: 240 } }),
      rule(),
      h2('1. What we are asking'),
      p('Foundation for Resilience Actions (“we”) makes video tutorials that show new users how to use the India Resilience Tool. We would like to record you reading a short script, and use that recording to create a computer-generated voice that sounds like you. That voice will then read the narration of the tutorials, in the role of the teacher or the learner.'),
      h2('2. How your voice will be used'),
      bullet('We use open-source AI voice software that runs on our own computers. Your recordings are not uploaded to any outside voice-cloning service.'),
      bullet('The generated voice will only read narration for the India Resilience Tool tutorials and their future updates. You can see the scripts on request before the videos are published.'),
      bullet('We may adjust the speed, volume and timing of the generated speech, and edit it to fit the video.'),
      h2('3. What we will not do'),
      bullet('Use your voice, or the voice made from it, for any other purpose, product or organisation.'),
      bullet('Make your voice say anything outside the tutorial narration, including advertising, political, personal or misleading statements.'),
      bullet('Sell or share your recordings or voice model, except as part of the published videos.'),
      bullet('Present the generated voice as you speaking live, or use it to identify or impersonate you.'),
      h2('4. Storing your recordings'),
      p('Your recordings, their transcripts and the voice model made from them are stored on our systems, and only the tutorial team can access them. We keep them while the tutorials are in use. We delete them within 30 days of your withdrawing consent, or of the tutorials being retired, whichever comes first.'),
      h2('5. Your choices'),
      p('Taking part is voluntary. You can withdraw your consent at any time, without giving a reason, by writing to the contact person below. When you withdraw:'),
      bullet('we stop making new narration with your voice straight away;'),
      bullet('we delete your recordings, transcripts and voice model within 30 days;'),
      bullet('we re-voice or remove the published tutorials that use your voice within 60 days.'),
      p('You may also ask to see, correct or delete the personal information we hold about you.'),
      h2('6. Contact person'),
      line('Name:  '),
      line('Email / phone:  '),
      pageBreak(),
      h2('7. Your consent'),
      p('Please tick each box you agree to. The first four are needed to take part.'),
      tick('I have read this form, or had it explained to me, and I have had the chance to ask questions.'),
      tick('I am 18 years of age or older.'),
      tick('I agree to be recorded reading the tutorial script.'),
      tick('I agree that my recordings may be used to create a generated voice that narrates the India Resilience Tool tutorials, as described above.'),
      p([b('Where the tutorials may be shown')], { spacing: { before: 200, after: 80 } }),
      tick('In training sessions with partners and users of the tool.'),
      tick('Publicly, on the India Resilience Tool website and on online video platforms.'),
      p([b('Credit')], { spacing: { before: 200, after: 80 } }),
      tick('Please credit me by name in the videos as:  ____________________________'),
      tick('Please do not credit me by name.'),
      p([b('Payment')], { spacing: { before: 200, after: 80 } }),
      p('This contribution is:   ☐ voluntary and unpaid      ☐ paid: _______________________'),
      h2('8. Signatures'),
      p([b('Voice role:   '), new TextRun(`${box} Teacher      ${box} Learner`)]),
      line('Participant name:  '),
      line('Signature:  '),
      line('Date:  '),
      p('', { spacing: { after: 200 } }),
      line('For Foundation for Resilience Actions, name:  '),
      line('Designation:  '),
      line('Signature:  '),
      line('Date:  '),
      p([i('Please keep a copy of this signed form for your records.')], { spacing: { before: 300 } }),
    ],
  }],
});

fs.mkdirSync(OUT, { recursive: true });
Promise.all([
  Packer.toBuffer(scripts).then((buf) => fs.writeFileSync(path.join(OUT, 'voice_reading_scripts.docx'), buf)),
  Packer.toBuffer(consent).then((buf) => fs.writeFileSync(path.join(OUT, 'voice_consent_form.docx'), buf)),
]).then(() => console.log('wrote', OUT));
