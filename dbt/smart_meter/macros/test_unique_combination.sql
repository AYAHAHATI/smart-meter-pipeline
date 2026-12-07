{#
    Test générique : la combinaison de plusieurs colonnes est unique.
    (équivalent de dbt_utils.unique_combination_of_columns, sans package)
    Le test échoue s'il renvoie au moins une ligne.
#}
{% test unique_combination(model, columns) %}

select {{ columns | join(', ') }}, count(*) as nb
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1

{% endtest %}
