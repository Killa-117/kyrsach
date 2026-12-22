\set ON_ERROR_STOP on
--
\timing on
-- dsltkztv lkz dhtvtyb jnltkmye. nf,kbwe 
CREATE TEMP TABLE run_clock AS
SELECT clock_timestamp() AS started_at;


DO $$
DECLARE
    sber_dir text := '/tmp/novay6/финал/sber_for_sql_parquet';
    alfa_dir text :=  '/tmp/novay6/финал/alfa';
    n_sber integer;
    n_alfa integer;
BEGIN
    DROP SCHEMA IF EXISTS prep_work CASCADE;
    CREATE SCHEMA prep_work;
    CREATE SCHEMA IF NOT EXISTS ml;
END
$$;


-- временная таблица для дат траназкций, так как надо найти сначала сегодня прийдется все обходить 2 раза   
CREATE TEMP TABLE sber_max_date (max_date timestamp);


DO $$ -- перебираем файлы. подключаемся к временным таблицам. Основаня суть в том чтобы не пытаться в  1 теремок впихнуть 1.5 млн медевей
-- а в том чтобы впихнуть пару тысяч медеведей в временный терем, найти сегодняшняго а осталньых просто в горящие машины посадить. 
-- сегодня по сути одно из самых важных значений
DECLARE
    sber_dir text := '/tmp/novay6/csv/sber_for_sql_parquet';
    f text; 
    file_count  integer := 0;
BEGIN
    FOR f IN
        SELECT filename FROM  pg_ls_dir(sber_dir) AS files(filename) ORDER BY filename
    LOOP -- начинаем цикл 
        file_count := file_count + 1; -- костыль?
-- временная таблица чтобы читать данные не дропая в бдшку
        EXECUTE format( 
            'CREATE FOREIGN TABLE prep_work.sber_current ( 
                client_id text,
                amounts float8[],
                event_times timestamp[],
                event_types bigint[])
            SERVER parquet_local_srv
            OPTIONS (filename %L)',
            rtrim(sber_dir, '/') || '/' || f --сборка пути 
        );

        INSERT INTO sber_max_date  (max_date)  -- добавляем в таблицу максимальное сегодня из найденных 
        SELECT MAX(event_time) FROM  (SELECT UNNEST(event_times) AS event_time FROM prep_work.sber_current) q; 
        DROP FOREIGN TABLE prep_work.sber_current; --дропаемся
    END LOOP; 
END
$$;


-- Признаки  сохраняются  пока файлы обрабатываются по одному 
-- 1 строка 1 клиент
CREATE TEMP TABLE sber_features (
    client_id text,
    n_trx bigint,
    total_amt float8,
    mean_amt float8,
    std_amt float8,
    min_amt float8,
    max_amt float8,
    n_event_types bigint,
    n_trx_last_30d bigint,
    n_trx_last_90d bigint,
    days_since_last_trx integer
);


-- Второй проход  считаем признаки для каждого  файла и сразу удаляем внешнюю таб
-- по сути все тоже самое что выше но с признаками уже
DO $$
DECLARE
    sber_dir text := '/tmp/novay6/csv/sber_for_sql_parquet';
    f text;
    file_count integer := 0;
BEGIN
    FOR f IN
        SELECT filename
        FROM pg_ls_dir(sber_dir) AS files(filename)
        ORDER BY filename
    LOOP
        file_count := file_count + 1;
        EXECUTE format(
            'CREATE FOREIGN TABLE prep_work.sber_current (
                client_id text,
                amounts float8[],
                event_times timestamp[],
                event_types bigint[]
            )
            SERVER parquet_local_srv
            OPTIONS (filename %L)',
            rtrim(sber_dir, '/') || '/' || f -- не трогать
        );

        INSERT INTO sber_features
        SELECT
        -- лишь бы оно запустилось, лишь бы оно запустилось
            f.client_id,
            COALESCE(CARDINALITY(f.amounts), 0)::bigint AS n_trx,
            COALESCE((SELECT SUM(x) FROM UNNEST(f.amounts) AS u(x)), 0)::float8 AS total_amt,
            COALESCE((SELECT  AVG(x) FROM UNNEST(f.amounts) AS u(x)), 0)::float8 AS mean_amt,
            COALESCE((SELECT STDDEV_POP(x) FROM UNNEST(f.amounts) AS u(x)), 0)::float8 AS std_amt,
            COALESCE((SELECT MIN(x) FROM UNNEST(f.amounts) AS u(x)),0)::float8 AS min_amt,
            COALESCE((SELECT MAX(x) FROM UNNEST(f.amounts) AS u(x)), 0)::float8 AS max_amt,
            COALESCE(( SELECT COUNT(DISTINCT x)  FROM UNNEST(f.event_types) AS u(x)),0)::bigint AS n_event_types,
            COALESCE(( SELECT COUNT(*) FROM UNNEST(f.event_times) AS u(x)  WHERE x >=(SELECT MAX(max_date) FROM sber_max_date) - interval '30 days'), 0 )::bigint AS n_trx_last_30d,
            COALESCE(( SELECT COUNT(*) FROM UNNEST(f.event_times) AS u(x) WHERE x >= (SELECT MAX(max_date) FROM sber_max_date) - interval '90 days' ), 0 )::bigint AS n_trx_last_90d,
            COALESCE((SELECT FLOOR(EXTRACT( EPOCH FROM ((SELECT MAX(max_date) FROM sber_max_date)- MAX(x) )) / 86400)::integer FROM UNNEST(f.event_times) AS u(x)), 0 ) AS days_since_last_trx FROM prep_work.sber_current AS f;
        DROP FOREIGN TABLE prep_work.sber_current;
    END LOOP;

END
$$;


--  создаём временную таблицу накопитель 
-- Каждая внешняя таблица удаляется сразу после копирования одного файла
CREATE TEMP TABLE alfa_all (
    alfa_id bigint,
    flag bigint,
    rn bigint,
    pre_since_confirmed float8,
    pre_pterm float8,
    pre_fterm float8,
    pre_till_fclose float8,
    pre_loans_credit_limit float8,
    pre_loans_outstanding float8,
    pre_loans_total_overdue float8,
    pre_loans_max_overdue_sum float8,
    pre_loans_credit_cost_rate float8,
    pre_loans5 float8,
    pre_loans530 float8,
    pre_loans3060 float8,
    pre_loans6090 float8,
    pre_loans90 float8,
    is_zero_loans_5 float8,
    is_zero_loans_530 float8,
    is_zero_loans_3060 float8,
    is_zero_loans_6090 float8,
    is_zero_loans90 float8,
    enc_loans_account_holder_type float8,
    enc_loans_credit_status float8,
    enc_loans_credit_type float8,
    pclose_flag float8,
    fclose_flag float8,
    enc_paym text
);


DO $$
DECLARE
    alfa_dir text := '/tmp/novay6/csv/alfa';
    f text;
    file_count integer := 0;
BEGIN
    FOR f IN
        SELECT filename
        FROM pg_ls_dir(alfa_dir) AS files(filename)
        ORDER BY filename
    LOOP
        file_count := file_count + 1;

        EXECUTE format(
            'CREATE FOREIGN TABLE prep_work.alfa_current (
                alfa_id bigint,
                flag bigint,
                rn bigint,
                pre_since_confirmed float8,
                pre_pterm float8,
                pre_fterm float8,
                pre_till_fclose float8,
                pre_loans_credit_limit float8,
                pre_loans_outstanding float8,
                pre_loans_total_overdue float8,
                pre_loans_max_overdue_sum float8,
                pre_loans_credit_cost_rate float8,
                pre_loans5 float8,
                pre_loans530 float8,
                pre_loans3060 float8,
                pre_loans6090 float8,
                pre_loans90 float8,
                is_zero_loans_5 float8,
                is_zero_loans_530 float8,
                is_zero_loans_3060 float8,
                is_zero_loans_6090 float8,
                is_zero_loans90 float8,
                enc_loans_account_holder_type float8,
                enc_loans_credit_status float8,
                enc_loans_credit_type float8,
                pclose_flag float8,
                fclose_flag float8,
                enc_paym text
            )
            SERVER csv_local_srv
            OPTIONS (
                filename %L,
                format %L,
                header %L,
                delimiter %L
            )',
            rtrim(alfa_dir, '/') || '/' || f,
            'csv',
            'true',
            ';');

        INSERT INTO alfa_all
        SELECT *  FROM prep_work.alfa_current;
        DROP FOREIGN TABLE prep_work.alfa_current;
    END LOOP;

END
$$;


-- Последняя запись клиента и история предыдущих кредитов 
-- max rn = last
CREATE TEMP TABLE alfa_history_ranked AS
WITH with_max AS ( SELECT alfa_id, MAX(rn) AS max_rn FROM alfa_all GROUP BY alfa_id)

SELECT a.*, m.max_rn FROM alfa_all AS a JOIN with_max AS m ON m.alfa_id = a.alfa_id;

-- pos с нуля для каждого 
CREATE TEMP TABLE alfa_prev AS
SELECT *, ROW_NUMBER() OVER ( PARTITION BY alfa_id ORDER BY rn ) - 1 AS pos FROM alfa_history_ranked WHERE rn < max_rn;

--отсалвяем историю записей , до last


-- флаг из ласт

CREATE TEMP TABLE alfa_last AS
SELECT DISTINCT ON (alfa_id)
       alfa_id,
       COALESCE(flag, 0)::bigint AS target_flag,
       COALESCE(pre_loans_credit_limit, 0)::float8 AS target_sum
FROM alfa_history_ranked WHERE rn = max_rn
ORDER BY alfa_id, rn DESC;


-- Разворачиваем историю платежей
CREATE TEMP TABLE alfa_paym AS
SELECT
    p.alfa_id,
    p.rn,
    u.ord,
    NULLIF(BTRIM(u.token), '')::float8 AS val FROM alfa_prev AS p
CROSS JOIN LATERAL UNNEST(
    STRING_TO_ARRAY(COALESCE(p.enc_paym, ''), ',')
) WITH ORDINALITY AS u(token, ord);


-- Признаки по кредитам
-- 1 - да, нет - 0
CREATE TEMP TABLE alfa_basic AS
SELECT alfa_id, COUNT(*)::bigint AS n_credits,
    SUM(CASE WHEN COALESCE(pre_loans5, 0) > 0
             THEN 1 ELSE 0 END)::bigint AS n_od5, 
    SUM(CASE WHEN COALESCE(pre_loans530, 0) > 0
             THEN 1 ELSE 0 END)::bigint AS n_od530,
    SUM(CASE WHEN COALESCE(pre_loans3060, 0) > 0
             THEN 1 ELSE 0 END)::bigint AS n_od3060,
    SUM(CASE WHEN COALESCE(pre_loans6090, 0) > 0
             THEN 1 ELSE 0 END)::bigint AS n_od6090,
    SUM(CASE WHEN COALESCE(pre_loans90, 0) > 0
             THEN 1 ELSE 0 END)::bigint AS n_od90,

    SUM(COALESCE(pre_loans_total_overdue, 0))::float8 AS total_overdue,
    SUM(COALESCE(pre_loans_credit_limit, 0))::float8 AS total_limit,
    SUM(COALESCE(pre_loans_outstanding, 0))::float8 AS total_out,

    AVG(pre_loans_credit_cost_rate)
        FILTER (WHERE pre_loans_credit_cost_rate > 0)::float8 AS mean_cost,

    SUM(CASE
            WHEN COALESCE(pre_loans_credit_limit, 0) <= 0 THEN 0.0
            WHEN COALESCE(pre_loans_credit_cost_rate, 0) <= 0 THEN
                pre_loans_credit_limit /
                GREATEST(1, COALESCE(pre_pterm, 360) / 30.0)
            ELSE --ежемесячный
                pre_loans_credit_limit *
                (pre_loans_credit_cost_rate / 1200.0) *
                POWER(1 + pre_loans_credit_cost_rate / 1200.0,
                GREATEST(1, COALESCE(pre_pterm, 360) / 30.0)) /
                (POWER(1 + pre_loans_credit_cost_rate / 1200.0, GREATEST(1, COALESCE(pre_pterm, 360) / 30.0)) - 1)
        END
    )::float8 AS monthly_debt
FROM alfa_prev GROUP BY alfa_id;

-- среднее, макс, мин, стандартное  
CREATE TEMP TABLE alfa_paym_agg AS
SELECT
    alfa_id,
    AVG(val)::float8 AS paym_mean,
    MAX(val)::float8 AS paym_max,
    MIN(val)::float8 AS paym_min,
    STDDEV_POP(val)::float8 AS paym_std,
    AVG(CASE WHEN val >= 2 THEN 1.0 ELSE 0.0 END)::float8 AS paym_ever_bad
FROM alfa_paym WHERE val IS NOT NULL GROUP BY alfa_id;

-- среднее плохое
CREATE TEMP TABLE alfa_paym_recent AS
WITH r AS ( SELECT
        alfa_id,
        val,
        ROW_NUMBER() OVER (
            PARTITION BY alfa_id
            ORDER BY rn DESC, ord  DESC
        ) AS rn_rev
    FROM alfa_paym WHERE val IS NOT NULL)
SELECT
    alfa_id,
    AVG(val)::float8 AS paym_last3_mean,
    AVG(CASE WHEN val >= 2 THEN 1.0 ELSE 0.0 END)::float8 AS paym_recent_bad
FROM r WHERE rn_rev <= 3 GROUP BY alfa_id;

-- анализ лимита в истории 
-- ~ ,макс, разброс, уникальные
CREATE TEMP TABLE alfa_limits AS
SELECT
    alfa_id,
    COUNT(*)::bigint AS n_limits,
    AVG(lim)::float8 AS mean_level,
    MAX(lim)::float8 AS max_level,
    COALESCE(STDDEV_POP(lim), 0)::float8 AS level_std,
    COUNT(DISTINCT lim)::bigint AS level_unique,
    AVG(CASE WHEN rn_rev <= 3 THEN lim END)::float8 AS avg_last3,
    AVG(CASE WHEN rn_rev > 1 THEN lim END)::float8 AS avg_earlier
FROM (
    SELECT
        alfa_id,
        pre_loans_credit_limit AS lim,
        ROW_NUMBER() OVER (
            PARTITION BY alfa_id
            ORDER BY rn DESC
        ) AS rn_rev
    FROM alfa_prev  WHERE COALESCE(pre_loans_credit_limit, 0) > 0) q
GROUP BY alfa_id;

--ласт запись клиента 
CREATE TEMP TABLE alfa_last_prev AS
SELECT DISTINCT ON (alfa_id)
       alfa_id,
       COALESCE(pre_loans_credit_limit, 0)::float8 AS last_limit,
       COUNT(*) OVER (PARTITION BY alfa_id)::bigint AS n_prev
FROM alfa_prev ORDER BY alfa_id, rn DESC;


CREATE TEMP TABLE alfa_corr AS
SELECT
    alfa_id,
    COALESCE( CORR(pos::float8, pre_loans_credit_limit),0)::float8 AS rn_corr
FROM alfa_prev GROUP BY alfa_id;


-- Итоговые признаки  
CREATE TEMP TABLE alfa_features AS
SELECT
    b.alfa_id,
    b.n_credits,
    b.n_od5,
    b.n_od530,
    b.n_od3060,
    b.n_od6090,
    b.n_od90,

    COALESCE(b.total_overdue, 0) AS total_overdue,
    COALESCE(b.total_limit, 0) AS total_limit,
    COALESCE(b.total_out, 0) AS total_out,

    CASE
        WHEN b.total_limit > 0 THEN b.total_out / b.total_limit
        ELSE 0
    END AS util,

    COALESCE(b.mean_cost, 0) AS mean_cost,
    COALESCE(b.monthly_debt, 0) AS monthly_debt,

    COALESCE(pa.paym_mean, 0) AS paym_mean,
    COALESCE(pa.paym_max, 0) AS paym_max,
    COALESCE(pa.paym_min, 0) AS paym_min,
    COALESCE(pa.paym_std, 0) AS paym_std,

    COALESCE(pr.paym_last3_mean, 0) AS paym_last3_mean,
    COALESCE(pr.paym_last3_mean, 0) - COALESCE(pa.paym_mean, 0)
        AS paym_trend,
    COALESCE(pr.paym_recent_bad, 0) AS paym_recent_bad,
    COALESCE(pa.paym_ever_bad, 0) AS paym_ever_bad,

    COALESCE(lm.mean_level, 0) AS mean_level,
    COALESCE(lm.max_level, 0) AS max_level,
    COALESCE(lm.level_std, 0) AS level_std,
    COALESCE(lm.level_unique, 0) AS level_unique,

    CASE
        WHEN COALESCE(lm.n_limits, 0) >= 3 THEN COALESCE(lm.avg_last3, 0) - COALESCE(lm.mean_level, 0)
        ELSE 0
    END AS level_trend,

    CASE
        WHEN COALESCE(lp.n_prev, 0) >= 2 AND COALESCE(lm.n_limits, 0) >= 2
            THEN lp.last_limit - COALESCE(lm.avg_earlier, 0)
        ELSE 0
    END AS level_diff_last,

    COALESCE(c.rn_corr, 0) AS rn_corr,
    l.target_flag,
    l.target_sum
FROM alfa_basic AS b
JOIN alfa_last AS l
  ON l.alfa_id = b.alfa_id
LEFT JOIN alfa_paym_agg AS pa
  ON pa.alfa_id = b.alfa_id
LEFT JOIN alfa_paym_recent AS pr
  ON pr.alfa_id = b.alfa_id
LEFT JOIN alfa_limits AS lm
  ON lm.alfa_id = b.alfa_id
LEFT JOIN alfa_last_prev AS lp
  ON lp.alfa_id = b.alfa_id
LEFT JOIN alfa_corr AS c
  ON c.alfa_id = b.alfa_id
WHERE b.n_credits >= 2;


-- Случайное сопоставление строк двух наборов
-- даем случайный порядковый номер каждой строке 
-- соединяем тупо по порядку 
SELECT setseed(0.42);

CREATE TEMP TABLE sber_ranked AS SELECT ROW_NUMBER() OVER (ORDER BY random())::bigint AS pair_no, * FROM sber_features;


SELECT setseed(0.43);

CREATE TEMP TABLE alfa_ranked AS
SELECT ROW_NUMBER() OVER  (ORDER BY random())::bigint AS pair_no,
       *
FROM alfa_features;


-- Сохраняем итог в обычную таблицу постгре
DROP TABLE IF EXISTS ml.training_data_build CASCADE;
DROP TABLE IF EXISTS ml.training_data CASCADE;

CREATE TABLE ml.training_data_build AS
SELECT
    s.client_id,
    s.n_trx,
    s.total_amt,
    s.mean_amt,
    s.std_amt,
    s.min_amt,
    s.max_amt,
    s.n_event_types,
    s.n_trx_last_30d,
    s.n_trx_last_90d,
    s.days_since_last_trx,

    a.n_credits,
    a.n_od5,
    a.n_od530,
    a.n_od3060,
    a.n_od6090,
    a.n_od90,
    a.total_overdue,
    a.total_limit,
    a.total_out,
    a.util,
    a.mean_cost,
    a.monthly_debt,
    a.paym_mean,
    a.paym_max,
    a.paym_min,
    a.paym_std,
    a.paym_last3_mean,
    a.paym_trend,
    a.paym_recent_bad,
    a.paym_ever_bad,
    a.mean_level,
    a.max_level,
    a.level_std,
    a.level_unique,
    a.level_trend,
    a.level_diff_last,
    a.rn_corr,
    a.target_flag,
    a.target_sum
FROM sber_ranked AS s
JOIN alfa_ranked AS a
  ON a.pair_no = s.pair_no;


ALTER TABLE ml.training_data_build
RENAME TO training_data;



DROP SCHEMA prep_work CASCADE;


-- Общее время и количество записанных строк.
\copy (SELECT clock_timestamp() - started_at AS total_elapsed, (SELECT COUNT(*) FROM ml.training_data) AS rows_written FROM run_clock) TO '/tmp/sql_time_v2.txt' WITH (FORMAT csv, HEADER true)
