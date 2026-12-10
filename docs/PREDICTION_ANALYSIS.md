# Sample prediction analysis

This analysis uses the **10-million-row EMR sample**, which yielded 63,805 scored trigrams. Continuations are listed in descending score order, with alphabetical tie-breaking for reporting. Seven ordinary two-word prefixes and one abbreviation had at least five continuations in this sample. Two additional tokenization probes show how punctuation and numbering affect the output.

| Prefix | Top five continuations | Judgment |
|---|---|---|
| `african american` | jazz, preaching, feminists, entrepreneurs, hair | All five are plausible continuations in books about culture, religion, identity, or work. |
| `british government` | ?, shall, protested, offices, £ | The three words fit formal or historical writing. The question mark and pound sign expose punctuation and currency tokens in the output. |
| `civil war` | general, naval, •, movement, merely | `general` and `naval` fit military writing. The bullet is a formatting token, and `merely` would usually need more context. |
| `democratic party` | ranks, secured, congress, issued, faithful | `ranks` and `faithful` fit common political phrases. `secured` and `issued` can start clauses whose subject is the party. |
| `english language` | stock, better, implies, appeared, intelligibly | Several continuations could occur in a longer sentence, but the list is weak as general-purpose suggestions. |
| `f supp` | 723, 446, 37, 514, 316 | The numeric continuations make sense as page numbers after the legal reporter abbreviation *F. Supp.*. |
| `foreign office` | correspondence, suggested, addressed, early, understood | `correspondence` is a strong completion. The verbs also fit prose about an institution’s actions. |
| `forest service` | roads, offices, administrative, activities, needs | The list is coherent for government and land-management writing. |
| `dr .` | hubert, bauer, thos, liu, sherwood | Names are plausible after a title. The period occupies its own token in this prefix. |
| `1 .` | 106, accept, 175, consumer, responsibility | This is consistent with numbered material, but the suggestions provide little value as ordinary next-word predictions. |

The sample includes casing normalization and stop-word filtering, while punctuation and numbers can still survive as tokens. The sample is a contiguous prefix of the input file, so these judgments describe its output. The final report needs ten actual word pairs selected from the full result. [Extract their top five](SUBMISSION.md) and judge the observed continuations.
