# Scoping brief: support answers for store staff

*The customer is fictional. This brief shows how the work was scoped.*

## Problem

Store staff at a café chain look for help while customers are waiting. Articles are exported from several tools, some are duplicated or out of date, and nobody knows which version is right. Staff call the support desk instead.

## Who is affected

| Person | Needs |
|---|---|
| Shift lead | A correct answer quickly, with a source to trust |
| Support desk | Fewer repeat calls about documented problems |
| Content owner | To see which articles are broken or missing |

## Agreed scope

- Load article exports and keep only the current version of each article.
- Set aside bad records with a reason, so the content owner can fix them.
- Return the best passages for a question, with the document ID.
- Measure search quality on a fixed set of questions.

Out of scope: a chat interface, access rules and live connections to source tools.

## Success measures

| Measure | Target | Now |
|---|---|---|
| Right article in the top 3 | 90% | 80% |
| Rejected records with a reason | 100% | 100% |
| Retired articles in search results | 0 | 0 |

The search target is not met yet.

## Decisions

| Decision | Reason | Cost |
|---|---|---|
| Keyword search first | Easy to explain, no model needed, gives a baseline | Misses synonyms |
| Rebuild tables on each run | Simple to reason about and rerun | Slower as content grows |
| Quarantine bad records | Nothing is lost silently | Someone must review them |

## Questions for the customer

1. Who owns each article, and how quickly can they fix a rejected one?
2. Which questions cause the most calls today?
3. Are any articles restricted to managers?
