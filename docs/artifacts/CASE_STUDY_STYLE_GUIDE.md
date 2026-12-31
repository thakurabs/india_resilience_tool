# Case study style guide

How to make an IRT case study look and read like the first one, *How hot will India's cities get for people who work outside?*

**Reference:** [`city_heat_article/article.template.html`](city_heat_article/article.template.html). Start a new case study by copying it.
If this guide and the template differ, the template is right; update the guide in the same commit. Values below were taken from it on
2026-12-29. Items marked **(user)** are the user's decisions. Do not change them without asking.

## 1. What a case study is

- One topic, complete in itself, and easy to read for all audiences **(user)**. Not a collection page or a news feature.
- About 1,500 to 1,800 words.
- It lives in the repo and is committed with every change, with its page kept in step **(user)**.

## 2. Page order

| Part | Purpose |
|---|---|
| Opening band | "Case study" label, the question as the title, a two- or three-sentence answer with the key numbers, and the main figure |
| The question | A person the reader can picture, then the question in bold |
| Measuring … | The measure in plain words, with a drawing. Define one plain term here (such as "extreme heat day") and use only that term afterwards |
| What we did | Up to five short numbered steps |
| What we found | The headline result in a few sentences |
| Blue band | One key number |
| Where in India … | Map, with a short State chart beside it |
| Place by place | One chart per group, each with a heading that states the finding |
| What this means | A short introduction, then advice cards by audience |
| Blue band | The human or economic cost, with its source |
| What this study cannot tell you | Limits, in plain words |
| Check your own city | Steps in the tool that cover every way to find a place, and a screenshot |
| For readers who want the details | Measure, models, scenarios, list, thresholds, sources |
| References | Every outside source, in alphabetical order, with a link. Keep the links in the text as well **(user, 2026-12-30)** |

## 3. Layout

- **One grid for the whole page (user).** Section headings go in a 300 px left column and all content in one right column, with a 44 px
  gap. The outer width is 1160 px including 20 px side padding, which makes the right column 776 px.
- Nothing is wider or narrower than its column. The opening and the blue bands have full-width backgrounds, but their contents sit on the
  same two columns.
- Headings stay in view while their section scrolls (`position: sticky; top: 28px`). Sections are 52 px apart.
- At 1080 px and below: one column (816 px at most), headings above the text and no longer sticky. At 640 px and below: pairs, cards and
  the map with its chart stack.

## 4. Type

The font is Outfit (400, 500, 600, 700) with Segoe UI as fallback. Sizes were matched to the
[technical documentation](https://dev.resilience.org.in/technical-documentation/) **(user)**.

| Element | Size | Weight | Notes |
|---|---|---|---|
| Title | 34 to 40 px | 600 | letter spacing -0.03em; gold line 90 × 4 px below |
| Section heading | 27 px | 600 | |
| Subheading | 18.4 px | 600 | states the finding, not the topic |
| Opening summary | 18.4 px | 400 | line height 1.55 |
| Body | 16 px | 400 | line height 1.72; justified above 640 px, only long words hyphenated |
| Notes and captions | 15 px | 400 | line height 1.55, left aligned |
| Links | as the text | 600 | heading blue, underlined on hover; always underlined on blue bands |
| Blue band number | 56 to 92 px | 600 | 44 to 58 px if it contains a word, with an 18 px label under it |
| Chart labels | 14 to 16 px | 400 | second line (State) 13.1 px |

## 5. Colour

| Use | Light | Dark | Name in the CSS |
|---|---|---|---|
| Headings, links, buttons, blue bands (website blue) **(user)** | `#0453a2` | `#8cc4f2` (bands `#0a3a6b`) | `--head` |
| Gold accent: title line, icon details | `#d2b450` | same | `--gold` |
| Body text | `#30495c` | `#d6e2ea` | `--ink` |
| Notes | `#4a5e75` | `#a7b8c5` | `--soft` |
| Page | `#ffffff` | `#10181f` | `--bg` |
| Opening band | `#f8f8f6` | `#151f27` | `--sand` |
| Panels and cards / their border | `#f6fafd` / `#bddbf0` | `#18242d` / `#30495a` | `--panel` / `--edge` |
| Thin rules | `#d4e6f1` | `#2c3e4a` | `--line` |
| Empty part of a bar | `#e6edf2` | `#263641` | `--track` |
| Map land | `#e9eef2` | `#22313b` | `--land` |

**Data colours, for heat:** `#ffffcc`, `#fedd7f`, `#fd9c42`, `#f23924`, `#b00026`, from low to high (`--h0` to `--h4`). No data is `#dcdcdc`.

- Use the data colours only for data, with the same class limits in every figure on the page. A large headline number may use the darkest one.
- In captions, name colours by hue ("blue-grey", "red"), not "dark" or "light", which swap in dark mode. The heat case study's State chart
  still says "Dark: 1990–2010"; that is right on the website, which is always light.
- **Not yet decided:** the data colours for other topics (rain, flood, drought, cold). Propose a five-step scale and get the user's
  agreement. The page colours stay the same.

## 6. Components

| Component | CSS class | Rules |
|---|---|---|
| Paired figure | `.pair` | Past on the left, future on the right, same positions in both. Pointing at an item outlines it everywhere on the page and shows its name above the pointer **(user)** |
| Controls | `.ctl`, `.seg` | Fields and buttons 44 px high. Fields have 8 px corners; buttons are pills, filled when selected |
| Explaining drawing | `.feel` | One flat drawing of a person in the middle, two short points with icons on each side |
| Blue band | `.big` | One number and one or two sentences. At most two per page |
| Map | `.geo`, `.map` | The tool's own State boundaries. Always show Lakshadweep and the Andaman and Nicobar Islands, enlarged, and say so in the caption |
| State bars | `.st` | Past in slate, future in red, with counts written out ("20 → 62 of 72"). Leave out rows that would mislead or show nothing **(user)**, and state the rule in the caption |
| Dot chart | `.rg` | One line per place, three dots in time order, the middle one largest, a dashed line at the threshold and the numbers on the right. Use it instead of long tables |
| Cards | `.cards` | Two by two, 16 px corners, a line icon in blue and gold, one audience each |

- Motion: one animation per page, played once when the figure is first seen, and none for people who turn motion off.
- No photographs **(user)**. No stock or AI-generated pictures of people.

## 7. Writing

- Short sentences and everyday words, at about a Grade 8 level.
- Write organisation names in full, never only the acronym **(user)**.
- Avoid wording that seems to play down danger **(user)**. Reread each strong sentence for a second meaning.
- Prefer figures people can picture ("34 million full-time jobs' worth of working time") to percentages **(user)**. Keep the exact meaning:
  working time is not the same as jobs lost.
- Leave out method details that raise questions without helping the reader **(user)**, but keep the limits section honest. In the main text
  say "the local area around the city", not "block".
- Say what a projection is not: not a forecast, not a single year, not a street or neighbourhood.
- Health and safety advice needs a source, or approval from someone suitable.

## 8. Numbers

- Use the mean of all published models, with every model counted equally, including TaiESM1 **(user, 2026-12-26)**.
- Every IRT number comes from the build script, never typed by hand. Claims made in words are tested in the script (`check_claims`), so a
  data update cannot quietly make a sentence wrong.
- Read outside facts at their source, and link them.
- Compare the values with irt.resilience.org.in before sharing.

## 9. Files

Each case study has its own folder in `docs/artifacts/<short_name>/`:

| File | Role |
|---|---|
| `article.template.html` | The text, edited by hand, with `{{tokens}}` for numbers |
| `index.html`, `facts.json`, data `.js` files | Generated |
| `<short_name>_for_website.html` | Generated single file for the website vendor: everything inside, always light, links open in a new tab |
| `img/` | Screenshots of the tool |
| `README.md` | Title, page link, how to rebuild, method and checks |

The heat case study is built by `tools/diagnostics/build_city_heat_article.py`. Reuse its `render`, `standalone`, `india_js` and `--check` approach.

## 10. Checks before sharing

- [ ] The build script's `--check` is clean, and the values match the live site.
- [ ] Desktop (1440 px), tablet (768 px) and phone (375 px): nothing runs off the side and all edges line up.
- [ ] Pointing at an item marks the right one everywhere, search works, and counts agree between figures.
- [ ] Light and dark both read well. With reduced motion on, the final state shows at once.
- [ ] The website file works alone in an empty folder and inside a frame.
- [ ] The steps for using the tool were tried on the live site without logging in.
- [ ] Someone at the Foundation has approved the map outline, any health advice and any outside figures.
