# Étape 5 — évaluation du moteur de fraude

Run `replay-20261220T221417Z`, évalué le 2026-12-20 22:46:21 UTC, en 2.0 s (pic mémoire du processus : 429 Mio).
Commande : `.\pf.ps1 fraud-eval -RunId replay-20261220T221417Z -ExpectedAlerts 589` (conteneur quality, delta-rs, sans JVM).
Configuration du rejeu hors ligne : `config/fraud_rules.yaml` actuelle, engine_version 1.0.0, update_position_on_alert = true ; engine_version du run : 1.0.0.
Aucune valeur de carte dans ce rapport : une carte n'apparaît que par les 12 premiers caractères de son jeton salé.

## Résultat : OK (6 contrôles bloquants sur 6)

| Contrôle bloquant | Résultat | Détail |
|---|---|---|
| a) parité streaming = rejeu hors ligne (par alert_id) | OK | 589 streaming vs 589 offline: 0 extra, 0 missing, 0 different |
| b) transactions alertées présentes dans Silver | OK | 589/589 alerts on a Silver row |
| c) rappel sur détectables = 100 % | OK | recall on detectable: VELOCITY 155/155, AMOUNT_OUTLIER non evaluable (0 detectable), GEO_IMPOSSIBLE 414/414 |
| d) aucun PAN (alert_id et card_token hexadécimaux, aucune suite de 13 à 19 chiffres) | OK | 0 problem(s) in 4123 text values |
| e1) aucun alert_id en double | OK | 0 duplicate copy(ies) of an alert_id |
| e2) nombre d'alertes = total du résumé du job | OK | 589 alerts in the file, 589 in the job summary |

## Entrées

- Alertes du run : `data/fraud/alerts_replay-20261220T221417Z.jsonl`, 589 lignes, sha256 `05cb23c8218fa9c7d30fec8de7f406a96803172e8d7469136afac7c2de5c16da`.
- Extraction `fraud-dump` du 2026-12-20 22:43:16 UTC : topic fraud-alerts, offsets p0 0..181, p1 0..191, p2 0..217, 589 messages lus, 589 alertes du run, erreurs de décodage 0.
- Tables du lac lues (version Delta) : bronze.transactions v7, quarantine.transactions_duplicates v1, quarantine.transactions_rejected v1, silver.transactions v1.

## Loi de conservation (recalculée sur le lac, termes du résumé du job)

- 67 094 = 19 + 1 453 + 65 622 : messages = poison + rejetés par les règles Silver + valides.
- 65 622 = 65 330 + 292 : valides = transactions uniques traitées + doublons ignorés.
- Rejeu hors ligne : 65 330 transactions Silver sur 60 297 cartes, 65 330 traitées, 0 doublon (Silver est déjà dédoublonné), 0 paiement en ville inconnue ; 589 alertes (VELOCITY 156, AMOUNT_OUTLIER 0, GEO_IMPOSSIBLE 433).

## Mesures par règle (non bloquantes)

| Règle | Alertes | VP | FP | FN | Précision | Précision « bon type » | Rappel brut | Rappel sur détectables |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| VELOCITY | 156 | 155 | 1 | 263 | 99,4 % | 99,4 % | 37,1 % (155/418) | 100,0 % (155/155) |
| AMOUNT_OUTLIER | 0 | 0 | 0 | 413 | — | — | — | non évaluable (0 détectable) |
| GEO_IMPOSSIBLE | 433 | 414 | 19 | 0 | 95,6 % | 95,6 % | 100,0 % (414/414) | 100,0 % (414/414) |
| Global | 589 | 569 | 20 | 676 | 96,6 % | 96,6 % | 45,7 % | 100,0 % (569/569) |

Définitions. Par règle R : alertes = transactions alertées par R ; VP = alertées et étiquetées fraude (tout type) ; FP = alertées sans fraude ; FN = étiquetées R et non alertées par R ; précision = VP / alertes ; précision « bon type » = alertées et étiquetées R / alertes ; rappel brut = étiquetées R alertées / étiquetées R ; rappel sur détectables = détectables alertées / détectables (détectable : visible par construction, calculé sur les données et les étiquettes seulement, `metrics.detectable_by_construction`). Global : alertes = couples (transaction, règle) ; VP, FP et précision portent sur les transactions alertées ; FN = fraudes sans aucune alerte ; une fraude ne compte comme trouvée (« bon type », rappels) que par la règle de son type.

## VELOCITY : par transaction et par épisode

- Par transaction : 155 alertées sur 155 détectables, 418 étiquetées. Seules les transactions à partir de la 5e d'une rafale dans la fenêtre de 10 min sont détectables : les 4 premières ne peuvent pas l'être.
- Par épisode (VELOCITY-labelled transactions of one card, canonical order, new episode after > 60 s of event_time) : 58 détectés sur 58 détectables, 74 épisodes ; tailles {'1': 5, '2': 3, '3': 6, '4': 2, '5': 10, '6': 21, '7': 11, '8': 16}.
- 16 épisodes non détectables (run 0 : 16 ; tailles {'1': 5, '2': 3, '3': 6, '4': 2}) : rafales tronquées, leur dernière transaction arrive 0,2 à 4,5 s avant la fin de leur run (arrêt du générateur au milieu d'une rafale).

## Alertes hors type (faux positifs et fraudes d'un autre type)

| Règle | Transaction | Carte (jeton) | Étiquette | Run | Contexte | Cause |
|---|---|---|---|---:|---|---|
| GEO_IMPOSSIBLE | `c64cdd8f-1294-4db9-912a-f5e1ac4e0977` | `d18e50b78ed4…` | aucune | 0 | Dubaï (run 0) → Oujda, 5536,4 km en 131,1 s, 151 995 km/h | position posée par une fraude (même run) |
| GEO_IMPOSSIBLE | `f4afe226-7b89-4ba6-ba2b-7120b18d224f` | `d98f723b1073…` | aucune | 0 | Londres (run 0) → New York, 5570,2 km en 68,5 s, 292 712 km/h | position posée par une fraude (même run) |
| GEO_IMPOSSIBLE | `637c6298-3186-418c-933b-7aa9e7f2c8b2` | `e4468f637c9b…` | aucune | 1 | New York (run 0) → Casablanca, 5800,6 km en 251,2 s, 83 117 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `d40a871c-b63e-49d8-8202-ebbcd0a98bda` | `ac1a4c36a7da…` | aucune | 1 | Bruxelles (run 0) → Fès, 2019,3 km en 257,0 s, 28 285 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `40fe08a1-0169-4d34-a29c-87acada2cb12` | `48f393af64f9…` | aucune | 1 | Paris (run 0) → Fès, 1758,3 km en 261,0 s, 24 255 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `b915b62b-7b2a-4fb8-bdb6-6cdac07eaff9` | `6dce456ae2bd…` | aucune | 1 | Paris (run 0) → Casablanca, 1888,2 km en 319,0 s, 21 310 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `122798a1-49ce-43a0-81dd-5cb0a19be536` | `bc0e1cf1c54c…` | aucune | 1 | Dubaï (run 0) → Fès, 5827,3 km en 319,0 s, 65 758 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `8b79351d-86c3-49d2-80e7-6d3fbef60169` | `c23ba6967197…` | aucune | 1 | New York (run 0) → Oujda, 6199,5 km en 314,3 s, 71 014 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `a4fffc7f-b3b0-40f8-9b6e-528a9c108437` | `d9b7ed613abc…` | aucune | 1 | New York (run 0) → Oujda, 6199,5 km en 305,1 s, 73 158 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `6fbfa8dd-9b95-40d1-967b-188c067aad9c` | `bf5acd37162d…` | aucune | 1 | Paris (run 0) → Marrakech, 2102,2 km en 300,9 s, 25 152 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `0ca2117b-4a87-432e-847e-4d59a08d6e3e` | `f9ca94e3ab4c…` | aucune | 1 | Madrid (run 0) → New York, 5768,0 km en 311,3 s, 66 697 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `8d06666f-adfa-42d7-8b27-d1ad27277b9f` | `ba944c95792f…` | aucune | 1 | Dubaï (run 0) → Agadir, 6320,1 km en 311,8 s, 72 973 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `3e5a7fc6-7147-4665-8a7d-213e57965124` | `4f761ece1092…` | aucune | 1 | Londres (run 0) → Oujda, 1876,4 km en 305,4 s, 22 119 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `582ed206-768d-44b5-954e-0bbdd02b860d` | `f2c83dfcc8dd…` | aucune | 1 | Bruxelles (run 0) → Tanger, 1865,4 km en 306,1 s, 21 939 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `e2677a9d-603c-4982-829a-8624257b71dd` | `04fa9a153dca…` | aucune | 1 | Paris (run 0) → Rabat, 1815,8 km en 331,4 s, 19 727 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `e797beb0-aca9-4720-915f-ac0c475724fd` | `68065275aeeb…` | aucune | 1 | Agadir (run 0) → Bruxelles, 2547,9 km en 309,0 s, 29 689 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `6e9f8f91-ed8b-435f-83c0-5efb12a00566` | `3aac936c41d1…` | aucune | 1 | Laâyoune (run 0) → Madrid, 1714,7 km en 328,0 s, 18 819 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `dbbb8c50-cd88-486f-b035-9703ed41d69b` | `491da71ce8fb…` | aucune | 1 | New York (run 0) → Paris, 5837,2 km en 478,5 s, 43 918 km/h | artefact inter-runs (relance du générateur) |
| GEO_IMPOSSIBLE | `20c49756-c24e-47a0-9881-df2b7e78744a` | `b038f159f761…` | aucune | 1 | Agadir (run 0) → Bruxelles, 2547,9 km en 324,0 s, 28 314 km/h | artefact inter-runs (relance du générateur) |
| VELOCITY | `f942e262-6595-4477-b324-c4033a2c9380` | `b75fe3e8c0ab…` | aucune | 1 | 6 transactions dans la fenêtre, runs [0, 1] | artefact inter-runs (relance du générateur) |

Répartition : VELOCITY : artefact inter-runs (relance du générateur) 1 ; AMOUNT_OUTLIER : aucune ; GEO_IMPOSSIBLE : position posée par une fraude (même run) 2, artefact inter-runs (relance du générateur) 17.

## AMOUNT_OUTLIER : non évaluable sur ce jeu

- 413 fraudes AMOUNT_OUTLIER étiquetées, 0 détectable : il faut 10 transactions d'historique sur la carte, et la carte la plus active du lac en a 9 au total (0 carte au-delà de 10). Raisons : {'history_lt_min': 413}. Aucune précision ni aucun rappel n'est publié pour cette règle sur le lac.
- Simulation en mémoire (`docs/preuves/etape5_outlier_simulation.json`, `.\pf.ps1 fraud-sim`) : rappel sur détectables 100,0 % (115/115), précision 22,1 % (556 alertes, 433 FP) ; variante sur log(montant), comparaison seulement : précision 80,4 %, rappel sur détectables 93,9 %.

## Lancements du générateur (runs : pas de trou de plus de 120 s de kafka_timestamp dans Bronze)

| Run | Début (UTC) | Fin (UTC) | Messages |
|---:|---|---|---:|
| 0 | 2026-12-17T15:36:33.017Z | 2026-12-17T15:41:03.216Z | 33 450 |
| 1 | 2026-12-17T15:45:03.473Z | 2026-12-17T15:46:21.910Z | 33 143 |
| 2 | 2026-12-18T01:33:03.182Z | 2026-12-18T01:33:13.133Z | 501 |

## Reproduire

```powershell
.\pf.ps1 fraud-dump -RunId replay-20261220T221417Z      # hôte : Kafka -> data/fraud/ (kafka, schema-registry)
.\pf.ps1 fraud-eval -RunId replay-20261220T221417Z -ExpectedAlerts 589   # conteneur quality (minio)
```

Détail alerte par alerte de la parité : `docs/preuves/etape5_parity.json` ; toutes les mesures : `docs/preuves/etape5_fraud_metrics.json`.
