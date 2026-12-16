# PayFlow — carnet d'apprentissage

Une section par étape : les concepts clés, puis 5 questions d'entretien.
Essaie d'y répondre **sans lire** les éléments de réponse.

---

## Étape 0 — Cadrage métier et conception

### Concepts clés

- **Autorisation vs règlement.** L'autorisation est la réponse immédiate au paiement ;
  le règlement est le transfert d'argent réel, fait plus tard. Les deux peuvent diverger,
  d'où le rapprochement.
- **Grain.** Avant de créer une table, on décide ce que représente une ligne.
  Ici, une ligne de fait = une transaction.
- **Données étiquetées.** Le générateur marque les fraudes qu'il injecte : on peut ainsi
  mesurer le moteur de fraude au lieu d'affirmer qu'il marche.
- **Minimisation des données.** On ne stocke que ce qui est nécessaire : le PAN complet
  ne sert à aucune analyse, donc il n'est jamais écrit.

### Questions d'entretien

1. **Pourquoi des données synthétiques plutôt que de vraies transactions ?**
   Les vraies données de carte sont protégées (loi 09-08, PCI DSS) et inaccessibles à un étudiant.
   Le synthétique permet aussi d'injecter des fraudes et des anomalies en quantité connue,
   donc de mesurer la détection.
2. **Quelle différence entre une autorisation et un règlement ?**
   L'autorisation dit si le paiement est accepté, au moment du paiement. Le règlement est le
   mouvement d'argent, souvent à J+1. Une transaction autorisée peut être annulée,
   modifiée (pourboire) ou réglée deux fois.
3. **Pourquoi masquer le PAN, et pourquoi un hachage avec sel ?**
   Pour respecter la loi 09-08 et réduire l'impact d'une fuite. Le hachage permet de relier
   les transactions d'une carte sans connaître son numéro ; le sel empêche de retrouver le PAN
   en hachant toutes les combinaisons possibles.
4. **Pourquoi des règles de fraude plutôt qu'un modèle de machine learning ?**
   Les règles sont explicables : en banque, un blocage de carte doit être justifié au client
   et à l'audit. Sans historique étiqueté réel, un modèle n'aurait rien de fiable pour apprendre.
   Les alertes produites pourront plus tard servir à entraîner un modèle.
5. **Pourquoi exclure l'e-commerce de la règle de géo-impossibilité ?**
   En ligne, la ville est celle du commerçant, pas celle du client : la règle produirait
   des faux positifs.
