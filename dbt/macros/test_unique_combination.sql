{# Test générique : vérifie qu'une combinaison de colonnes est unique (clé composite).
   Usage dans un schema.yml :
     data_tests:
       - unique_combination:
           columns: [date_day, shift_id]
   Le test échoue (renvoie des lignes) s'il existe au moins un doublon. #}
{% test unique_combination(model, columns) %}

SELECT
    {{ columns | join(', ') }},  -- les colonnes de la clé composite
    COUNT(*) AS n_rows           -- nombre de lignes pour cette combinaison
FROM {{ model }}
GROUP BY {{ columns | join(', ') }}  -- regroupe par combinaison de colonnes
HAVING COUNT(*) > 1                  -- garde uniquement les combinaisons en doublon

{% endtest %}