 \set ON_ERROR_STOP on
\timing on

 CREATE TEMP TABLE run_clock AS
SELECT clock_timestamp() AS started_at;  

 
-- Это нужно  чтобы логарифмировать данные для модели не меняя исходную таблицу  
CREATE TEMP TABLE all_data AS
SELECT * FROM ml.training_data;  
--логарифм
UPDATE all_data SET total_amt = ln(1 + total_amt) WHERE total_amt >= 0; 
UPDATE all_data SET mean_amt = ln(1 + mean_amt) WHERE mean_amt  >= 0;  
UPDATE all_data SET std_amt = ln(1 + std_amt) WHERE std_amt   >= 0;  
UPDATE all_data SET max_amt = ln(1 + max_amt) WHERE max_amt   >= 0;  
UPDATE all_data SET n_trx = ln(1 + n_trx) WHERE n_trx     >= 0; 


-- переносим все столбцы из рабочей таблицы
-- примерно 20пр строк помечаем как проверочные
SELECT setseed(0.44); 

CREATE TEMP TABLE split_data AS
SELECT *,(random() < 0.2) AS is_val   FROM all_data;                   

CREATE TEMP TABLE train_data AS
SELECT * FROM split_data WHERE NOT is_val; --оставляем  строки для обучения

CREATE TEMP TABLE val_data AS
SELECT * FROM split_data WHERE is_val; -- оставляем строки для проверки

DROP TABLE IF EXISTS
    reg_model,
    reg_model_info,
    reg_model_summary,
    reg_model_group
CASCADE;            


SELECT madlib.forest_train(
    'train_data', -- таблица с данными для обучения
    'reg_model', -- имя таблицы куда MADlib сохранит модель
    'client_id', -- столбец  идентификатор клиента
    'target_sum', -- столбе значение которого модель будет предсказывать

    concat_ws(',',
        'n_trx',                
        'total_amt',             
        'mean_amt',              
        'std_amt',               
        'min_amt',             
        'max_amt',               
        'n_event_types',        
        'n_trx_last_30d',        
        'n_trx_last_90d',       
        'days_since_last_trx',   
        'n_credits',             
        'n_od5',                 
        'n_od530',               
        'n_od3060',              
        'n_od6090',              
        'n_od90',                
        'total_overdue',         
        'total_limit',          
        'total_out',            
        'util',                  
        'mean_cost',            
        'monthly_debt',          
        'paym_mean',             
        'paym_max',              
        'paym_min',            
        'paym_std',             
        'paym_last3_mean',       
        'paym_trend',            
        'paym_recent_bad',       
        'paym_ever_bad',         
        'mean_level',            
        'max_level',             
        'level_std',             
        'level_unique',         
        'level_trend',           
        'level_diff_last',       
        'rn_corr'                
    ), 

    NULL, 
    NULL, 
    180::integer, -- исло деревьев
    NULL::integer, 
    FALSE::boolean, 
    1::integer, 
    20::integer, -- максимальная глубина деревьев
    20::integer, -- минимальное число строк для     узла
    5::integer, -- минимальное число строк в листе
    7::integer,  
    NULL, 
    FALSE 
);


DROP TABLE IF EXISTS reg_pred CASCADE; 

SELECT madlib.forest_predict(
    'reg_model', -- обученная модель
    'val_data', 
    'reg_pred', -- таблица, куда записать предсказания
    'response' -- режим предсказания для регрессии
);

DROP TABLE IF EXISTS reg_metrics CASCADE; 

SELECT madlib.r2_score(
    'reg_pred', -- таблица с предсказаниями
    'reg_metrics', -- таблица для результата метрики
    'estimated_response', 
    'target_sum' 
);

SELECT
    'Регрессия R2' AS metric, 
FROM reg_metrics; 

DROP TABLE IF EXISTS reg_mae CASCADE; 

SELECT madlib.mean_abs_error(
    'reg_pred', 
    'reg_mae', 
    'estimated_response', 
    'target_sum' 
);


CREATE TEMP TABLE train_balanced AS
SELECT t.* 
FROM train_data AS t 
CROSS JOIN LATERAL generate_series(1, -- первое повторение
    CASE
        WHEN t.target_flag = 1 THEN 15 
        ELSE 1 -
    END
) AS g(n);


DROP TABLE IF EXISTS
    cls_model,
    cls_model_info,
    cls_model_summary,
    cls_model_group
CASCAD;
SELECT madlib.forest_train(
    'train_balanced', 
    'cls_model', 
    'client_id', 
    'target_flag', 

    concat_ws(',',
        'n_trx',                 
        'total_amt',             
        'mean_amt',             
        'std_amt',               
        'min_amt',              
        'max_amt',               
        'n_event_types',         
        'n_trx_last_30d',        
        'n_trx_last_90d',       
        'days_since_last_trx',   
        'n_credits',             
        'n_od5',                 
        'n_od530',              
        'n_od3060',              
        'n_od6090',              
        'n_od90',                
        'total_overdue',         
        'total_limit',           
        'total_out',             
        'util',                  
        'mean_cost',            
        'monthly_debt',         
        'paym_mean',             
        'paym_max',              
        'paym_min',            
        'paym_std',             
        'paym_last3_mean',     
        'paym_trend',            
        'paym_recent_bad',       
        'paym_ever_bad',        
        'mean_level',           
        'max_level',             
        'level_std',            
        'level_unique',          
        'level_trend',       
        'level_diff_last',       
        'rn_corr'),  

    NULL, 
    NULL, 
    180::integer, -- исло деревьев
    NULL::integer, 
    FALSE::boolean, 
    1::integer, 
    20::integer, -- максимальная глубина деревьев
    20::integer, -- минимальное число строк для     узла
    5::integer, -- минимальное число строк в листе
    7::integer,  
    NULL, 
    FALSE 
);

DROP TABLE IF EXISTS cls_pred CASCADE; 
SELECT madlib.forest_predict(
    'cls_model', -- обученная классификационная модель
    'val_data', -- данные, на которых проверяем модель
    'cls_pred', -- таблица, куда записать предсказания
    'prob');

 DROP TABLE IF EXISTS cls_metrics CASCADE; - 

SELECT madlib.area_under_roc(
    'cls_pred', -- таблица с предсказаниями
    'cls_metrics', -- таблица для результата метрики
    'estimated_prob_1', -- предсказанная вероятность  класса 1
    'target_flag' -- настоящий класс
);

 
 SELECT
    clock_timestamp() - started_at AS total_elapsed,  
    (SELECT COUNT(*) FROM ml.training_data) AS rows_in_training_data  
FROM run_clock; 
\copy (SELECT clock_timestamp() - started_at AS total_elapsed FROM run_clock) TO 'time_sql_lern.txt'


