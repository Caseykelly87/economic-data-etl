-- The comparison periods (macros/comparison_periods.sql) on hand-worked
-- windows. The rule: recent is the latest three complete months (a month
-- is complete when the data reaches its last day), pop the same number of
-- months before it, yoy the same months a year earlier. Under six
-- complete months recent shrinks to half; under two it is the whole
-- window with no comparisons. A comparison starting before the window
-- is left out. Returns every expected row that is missing and every
-- produced row that is not expected.
with windows as (

    select * from (values
        ('two full years',        date '2024-01-01', date '2025-12-31'),
        ('ends mid-month',        date '2024-01-01', date '2026-01-03'),
        ('two partial months',    date '2024-01-15', date '2024-03-10'),
        ('no complete month',     date '2024-01-01', date '2024-01-20'),
        ('eight months',          date '2024-01-01', date '2024-08-31'),
        ('starts mid-month',      date '2024-02-10', date '2024-03-31'),
        ('leap February',         date '2024-01-01', date '2024-02-29'),
        ('fifteen months',        date '2023-03-01', date '2024-05-31'),
        ('one day',               date '2024-05-05', date '2024-05-05')
    ) as cases (case_name, window_start, window_end)

),

expected as (

    select * from (values
        ('two full years',     'recent', date '2025-10-01', date '2025-12-31'),
        ('two full years',     'pop',    date '2025-07-01', date '2025-09-30'),
        ('two full years',     'yoy',    date '2024-10-01', date '2024-12-31'),
        ('ends mid-month',     'recent', date '2025-10-01', date '2025-12-31'),
        ('ends mid-month',     'pop',    date '2025-07-01', date '2025-09-30'),
        ('ends mid-month',     'yoy',    date '2024-10-01', date '2024-12-31'),
        ('two partial months', 'recent', date '2024-02-01', date '2024-02-29'),
        ('no complete month',  'recent', date '2024-01-01', date '2024-01-20'),
        ('eight months',       'recent', date '2024-06-01', date '2024-08-31'),
        ('eight months',       'pop',    date '2024-03-01', date '2024-05-31'),
        ('starts mid-month',   'recent', date '2024-03-01', date '2024-03-31'),
        ('leap February',      'recent', date '2024-02-01', date '2024-02-29'),
        ('leap February',      'pop',    date '2024-01-01', date '2024-01-31'),
        ('fifteen months',     'recent', date '2024-03-01', date '2024-05-31'),
        ('fifteen months',     'pop',    date '2023-12-01', date '2024-02-29'),
        ('fifteen months',     'yoy',    date '2023-03-01', date '2023-05-31'),
        ('one day',            'recent', date '2024-05-05', date '2024-05-05')
    ) as rows (case_name, period, period_start, period_end)

),

produced as (

    {{ comparison_periods('windows', ['case_name']) }}

)

(select 'missing' as problem, * from expected except select 'missing', * from produced)
union all
(select 'unexpected', * from produced except select 'unexpected', * from expected)
