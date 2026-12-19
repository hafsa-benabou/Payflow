# Étape 4 — taux de rejet et matrice de confusion

Généré par `.\pf.ps1 quality-rates` le 2026-12-19 00:26:47 UTC.
Versions Delta lues : `bronze.transactions` v7, `silver.transactions` v1, `quarantine.transactions_rejected` v1, `quarantine.transactions_duplicates` v1.

Lignes Bronze : **67094**.

## Matrice de confusion (type injecté × résultat réel)

| type injecté | VALID | DUPLICATE | AMOUNT_NOT_POSITIVE | COUNTRY_NOT_ALLOWED | CURRENCY_NOT_ALLOWED | DECODE_ERROR | EVENT_TIME_IN_FUTURE | MERCHANT_MISSING |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| NONE | 65054 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| LATE_EVENT | 276 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| NON_POSITIVE_AMOUNT | 0 | 0 | 290 | 0 | 0 | 0 | 0 | 0 |
| INVALID_CURRENCY | 0 | 0 | 0 | 0 | 290 | 0 | 0 | 0 |
| INVALID_COUNTRY | 0 | 0 | 0 | 291 | 0 | 0 | 0 | 0 |
| MISSING_MERCHANT | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 281 |
| FUTURE_TIMESTAMP | 0 | 0 | 0 | 0 | 0 | 0 | 301 | 0 |
| DUPLICATE | 0 | 292 | 0 | 0 | 0 | 0 | 0 | 0 |
| POISON | 0 | 0 | 0 | 0 | 0 | 19 | 0 | 0 |

## Rappel par type injecté

| type | détecteur attendu | rappel |
|---|---|---:|
| NONE | VALID | 100.00 % |
| LATE_EVENT | VALID | 100.00 % |
| NON_POSITIVE_AMOUNT | AMOUNT_NOT_POSITIVE | 100.00 % |
| INVALID_CURRENCY | CURRENCY_NOT_ALLOWED | 100.00 % |
| INVALID_COUNTRY | COUNTRY_NOT_ALLOWED | 100.00 % |
| MISSING_MERCHANT | MERCHANT_MISSING | 100.00 % |
| FUTURE_TIMESTAMP | EVENT_TIME_IN_FUTURE | 100.00 % |
| DUPLICATE | DUPLICATE | 100.00 % |
| POISON | DECODE_ERROR | 100.00 % |

## Précision par détecteur

| détecteur | précision |
|---|---:|
| AMOUNT_NOT_POSITIVE | 100.00 % |
| COUNTRY_NOT_ALLOWED | 100.00 % |
| CURRENCY_NOT_ALLOWED | 100.00 % |
| DECODE_ERROR | 100.00 % |
| DUPLICATE | 100.00 % |
| EVENT_TIME_IN_FUTURE | 100.00 % |
| MERCHANT_MISSING | 100.00 % |
| VALID | 100.00 % |

## Faux positifs : 0

Aucun.

## Faux négatifs : 0

Aucun.

## Taux attendus et mesurés

| taux | attendu | mesuré | écart (point) |
|---|---:|---:|---:|
| rejet (quarantaine rejected) | 2.1939 % (1472) | 2.1939 % (1472) | +0.0000 |
| doublons (quarantaine duplicates) | 0.4352 % (292) | 0.4352 % (292) | +0.0000 |

Taux de rejet attendu = (anomalies injectées destinées au rejet + poison) / Bronze ; taux mesuré = lignes de quarantine/transactions_rejected / Bronze.

Poison : émis 19 (compteur console du producteur), présents dans Bronze 19, détectés (DECODE_ERROR) 19.

## Critères

| critère | valeur | verdict |
|---|---:|---|
| recall[NON_POSITIVE_AMOUNT] = 100 % | 1.0 | OK |
| recall[INVALID_CURRENCY] = 100 % | 1.0 | OK |
| recall[INVALID_COUNTRY] = 100 % | 1.0 | OK |
| recall[MISSING_MERCHANT] = 100 % | 1.0 | OK |
| recall[FUTURE_TIMESTAMP] = 100 % | 1.0 | OK |
| recall[POISON] = 100 % | 1.0 | OK |
| recall[DUPLICATE] = 100 % | 1.0 | OK |
| false positives = 0 | 0 | OK |
| |measured - expected| rejection rate <= 0.1 point | 0.0 | OK |
| |measured - expected| duplicate rate <= 0.1 point | 0.0 | OK |
| poison detected = poison in Bronze | 19 | OK |
| poison detected = poison emitted | 19 | OK |

**Résultat : OK**
