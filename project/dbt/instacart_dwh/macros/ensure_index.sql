{% macro ensure_index(index_name, relation, columns) -%}
    {#
        Идемпотентное создание индекса с лечением дефекта dbt-postgres:
        при rename-танце (table-материализация на каждом прогоне,
        incremental при --full-refresh) старая таблица уходит в __dbt_backup
        вместе с именами индексов, и "create index if not exists" пропускает
        создание, а последующий drop backup cascade уносит индексы.
        Поэтому перед созданием сбрасываем индекс по имени (квалифицированно
        по схеме) только в режимах, где backup существует:
        not is_incremental() покрывает table-модели, incremental при
        --full-refresh и первое создание таблицы.
        В обычном incremental-прогоне drop не выполняется и индекс
        не перестраивается.
    #}
    {% if not is_incremental() -%}
        drop index if exists {{ relation.schema }}.{{ index_name }};
    {%- endif %}
    create index if not exists {{ index_name }} on {{ relation }} ({{ columns }})
{%- endmacro %}