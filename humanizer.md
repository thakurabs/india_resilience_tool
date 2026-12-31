# Humanizer reference

## Purpose and scope

This file records the agreed guidance for making IRT documentation more natural, readable and accessible without weakening its scientific content. The initial target is the Technical Guidance Note, whose canonical text is `docs/technical_guidance_note.md`. Its generated version is `india_resilience_tool/app/assets/read_the_docs.html`.

The audience includes technical peers and policy and planning stakeholders. Retain the technical depth, policy context, citations, equations and qualifications needed by those readers. Humanizing means improving how the material is explained, rather than simply shortening it or making it informal.

## Agreed review checklist

1. **Break up overloaded sentences.** Separate definitions, methods, exceptions and interpretations when combining them makes a sentence hard to follow. The opening of §5.1 and the SPI derivation are initial candidates.

2. **Replace abstract wording with direct explanations.** For example, explain “metric-specific temporal reductions” as “each metric's rule for summarising annual values.” Retain technical terms where they add precision, with an explanation where needed.

3. **Explain the practical meaning before the calculation.** Introduce what a metric measures and how to read it before presenting equations and implementation details. Ensure the prose also explains the result for readers who skip the mathematics.

4. **Reduce repetition between sections.** Grid resolution, the historical baseline, analysis windows and static flood coverage recur throughout the note. Keep reminders that help readers entering a section directly, and link to the full explanation rather than repeating it unnecessarily.

5. **Group scientific cautions clearly.** Separate findings, interpretations and limitations. Give essential qualifications a clear place without burying the main explanation. Pay particular attention to the validation, aridity and wet-bulb sections.

6. **Remove rhetorical or editorial phrasing.** Prefer direct descriptions over expressions such as “The distortion compounds further,” “Two caveats, both material to interpretation,” and “close to a ninefold separation.” Preserve any useful quantitative comparison.

7. **Use natural sentence rhythm.** Vary sentence length and paragraph structure. Reduce formulaic openings such as “This section describes…” and “The following…”. Avoid giving every paragraph the same template.

8. **Keep terminology consistent and easy to follow.** Explain the relationships among baseline, reference period and calibration period without treating them as interchangeable. Introduce abbreviations near first use. Prefer readable metric names in explanatory prose, retaining internal identifiers where needed for reference.

9. **Make figure captions easy to scan.** Begin with what readers should notice, then explain how to read the figure and any essential qualification. Preserve units, labels identifying illustrative values, and scientific limitations. Avoid repeating the whole surrounding explanation.

10. **Remove authoring instructions from reader-facing material.** Review opening statements such as “Tone: Technically rigorous throughout” and “Tables are preferred over prose.” Retain material that helps readers navigate or interpret the document; keep drafting instructions outside the published prose.

11. **Reduce conspicuous punctuation and formatting patterns.** Replace double hyphens (`--`) used as prose punctuation and frequent em dashes (`—`) with full stops, commas, colons or parentheses as appropriate. Review excessive bolding and parenthetical interruptions. Preserve meaningful minus signs, numerical range marks such as 1990–2010, mathematical notation, identifiers, URLs and necessary hyphens such as “Late-century projection.” Punctuation alone does not establish AI authorship; the aim is natural writing rather than an authorship test.

## Scientific and editorial safeguards

- Preserve definitions, units, thresholds, comparison operators, baselines, aggregation order and the distinction between illustrative and measured values.
- Keep scientific qualifications and source attribution. Improve their placement and wording rather than deleting them to make claims sound more confident.
- Preserve the introduction's motivation, Indian policy context, geographic diversity and multi-hazard framing. The recently approved introduction should receive a light touch.
- Do not reintroduce the rejected paragraph characterising the SPI calibration record as short or comparing its length with WMO recommendations. Retain the approved factual explanation of calibration and interpretation.
- Treat any suspected scientific error as a separate issue to verify, rather than silently changing methodology during an editorial pass.
- Prioritise §§3.4, 4 and 5, where the prose is densest.
- Edit the canonical Markdown and regenerate the HTML when an approved document pass is applied.

## Completion record

Keep agreed guidance separate from completed work. Record the sections and checklist items actually addressed, relevant change IDs or commits, and validation performed after each approved pass.

| Change ID | Scope | Status | Validation |
|---|---|---|---|
| CHG-0738 | Eleven-point humanizer checklist for the Technical Guidance Note | Guidance recorded; first pass applied under CHG-0740 | See the pass record below |
| CHG-0739 | Create this root-level reference and completion record | Committed as `7c780fe` | Checked that all eleven agreed points and scientific safeguards are included |
| CHG-0740 | Humanizer pass across the Technical Guidance Note and regenerated HTML; link this reference from README and MANIFEST | Applied at the user's request on 2026-10-23 | Documentation tests: 45 passed, 3 skipped; content-preservation checks passed; desktop and mobile browser navigation passed |

### First document pass: CHG-0740

Reviewed the opening guidance, §§1–5, all figure captions and Appendix A against all eleven checklist points. The largest edits are in §§3.4, 4 and 5. The approved introduction was reviewed and retained unchanged. References retain their original bibliographic wording, including punctuation in published titles.

- Replaced author-facing tone and formatting instructions with guidance for readers.
- Split dense validation, aggregation, PET and SPI explanations into shorter paragraphs or lists. Explained practical meaning before calculations where needed.
- Removed the repeated analysis-period table in §4.3 and linked to §2.2.
- Clarified the roles of the baseline and historical reference period, expanded technical abbreviations, and used readable flood metric names alongside their identifiers.
- Simplified rhetorical wording, reduced inline emphasis, and removed em dashes from prose. Preserved range marks, minus signs, technical hyphens and Markdown table separators. Replaced baseline-table dash placeholders with “Not applicable.”
- Simplified selected figure captions while preserving scientific interpretation, illustrative labels and units. Figure artwork is unchanged.
- Separated scientific findings from interpretation limits, preserving the approved SPI calibration discussion and the distinction between missing and dry flood data.

Validation compares the revised text with the pre-pass commit: displayed equations, references, figure filenames and order, and the introduction are unchanged. Appendix metric tables are unchanged except for baseline placeholders and the plain-language replacement of “period-mean rolled up.” The HTML build retains all 14 figures and stays below its size limit. Three pytest checks were skipped because Node.js was unavailable to the Windows test interpreter; the separate Node browser harness covers desktop and mobile navigation.

### Published-evidence replacement: CHG-0743

At the user's request, replaced the exploratory Telangana comparison and Taylor-diagram explanation in §3.4 with the approved “Published evaluations over India” and “Implications for IRT” text. The replacement combines Jain et al. (2019), Varghese et al. (2025) and Roulo et al. (2026), distinguishing CMIP5 background from direct CMIP6 rainfall evaluations and source-data evidence from validation of IRT's derived indicators.

The four historical comparison figures are no longer embedded in the note. Their files and notebooks remain available as exploratory material. The regenerated HTML contains 10 figures. The equations, downstream metric definitions and India-specific limitations are unchanged. README, MANIFEST and the tools reference now describe the historical figure builder as an archive workflow.

Validation: 48 documentation and figure-presentation tests passed, with 3 Node-dependent checks skipped in the Windows test environment. All three study citations resolve to reference entries in the generated HTML. The separate browser harness checks desktop and mobile navigation.
