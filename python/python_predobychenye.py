import gc
import time
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

SBER_DIR = Path(r"\Downloads\Новая папка (6)\csv\sber_for_sql_parquet")
ALFA_DIR = Path(r"\Downloads\Новая папка (6)\csv\alfa")
OUT_DIR  = Path(r"\Downloads\Новая папка (6)\python_merge")

CHUNK_SIZE = 100_000
PAYM_CHUNK_SIZE = 25_000

OUT_DIR.mkdir(parents=True, exist_ok=True)
time_txt = OUT_DIR / "times.txt"
time_txt.write_text("", encoding="utf-8")

t_start = time.perf_counter()
#версия с чанков, попробую gc для скорости 

def log(msg):
    line = f"[{time.strftime('%H:%M:%S')}] {msg}"
    print(line, flush=True)
    with open(time_txt, "a", encoding="utf-8") as f:
        f.write(line +  "\n")


def count_trx(arr): #приримает массив из сбера со списком деняг и дат тарты деняг
    if arr is None: #вроде есть пару битых поэтому проверяем
        return 0
    return len(arr)  #вовзаращаем количество траназкций  


def sum_amt(arr): #считаем сумму всех траназкций, чтобы понять активность клиента
    if arr is None or len(arr) == 0:
        return 0.0
    return float(np.sum(arr))


def mean_amt(arr): #считаем просто средннне число  то есть среднее значение денег у человека 
    if arr is None or len(arr) == 0:
        return  0.0
    
    return float(np.mean(arr))

#перепиши наконце через групбай



def std_amt(arr):#считаем разброс 
    if arr is None or len(arr) == 0: #по логике если человек более тсабильный то лучше будет
        return 0.0
    return float(np.std(arr))#показываем насколько сильно значения друг от друга отличаются надо для обучения  


def min_amt(arr):
    if arr is None or  len(arr) == 0:
        return 0.0
    
    return float(np.min(arr))


def max_amt(arr):
    if arr is None or len(arr) == 0:
        return 0.0
    
    return float(np.max(arr))




def n_types(arr): #подсчет операций сколько типов человек делал , т оесть насколько разнообразные операции по счету
    if arr is None or len(arr) ==  0:
        return 0
    
    return len(set(arr))


def count_after(arr, date):  #сколько раз человек платил после даты 
    count = 0#нужно для признаков с днями 

    if  arr is None:
        return 0
   
    for t in arr:
        if t >= date:
            count += 1
    return count


def days_since_last(arr, date): #сколько дней прошло до так называемого сегодня (макс дата в данных сбера)
    if arr is None or len(arr) ==  0:
        return 0
    last = pd.Timestamp(max(arr))
    diff = date -  last
    return int(diff.total_seconds() // 86400)


def annuity(limit, rate, term): #считаем ~месячный платеж
    if limit is None or pd.isna(limit)  or limit <= 0:
        return  0.0
    if term is None or pd.isna(term) or term <=  0: #украл откуда то из инета :D надо не забыть удалить комент
        term = 360.0
    n = max(1.0, term / 30.0)
    if  rate is None or pd.isna(rate) or rate <= 0:
        return limit / n
    r = rate / 1200.0
    annuit = limit  * r * (1 + r) ** n /((1 + r)**n - 1)
    return annuit

# ищем "сегодня"
log("Сбер последняя дата:")
t = time.perf_counter()
sber_files = sorted(SBER_DIR.rglob("*.parquet"))#ищем все файлы паркует
print(f"Файлов Сбера - {len(sber_files)}") #чисто для себя

date = None #костыль 
for path in sber_files:
    parquet_file = pq.ParquetFile(path)
    for batch in parquet_file.iter_batches(batch_size=CHUNK_SIZE, columns=["event_times"]):
        df = batch.to_pandas()
        for arr in df["event_times"]: #ищем
            if arr is not None and len(arr) > 0:
                m = max(arr)
                if date is None or  m > date:
                    date  = m
        del df
        gc.collect()#очищаем оперативку 
    del parquet_file

date = pd.Timestamp(date)
log(f"'Сегондя'={date}, {time.perf_counter() - t:.1f} сек")





log("Сбер   признаки")
t = time.perf_counter()
cut30 = date - pd.Timedelta(days=30) 
cut90 = date - pd.Timedelta(days=90)
#считаем сколько транзакций было за 30 и 90 дней 
sber_parts = [] #теперь еще раз проходимся но уже для вычисления всех аргументов
for i, path in enumerate(sber_files, 1):
    tf = time.perf_counter()
    parquet_file = pq.ParquetFile(path)
    for batch in parquet_file.iter_batches(batch_size=CHUNK_SIZE):
        df = batch.to_pandas()

        df["file_no"] = i #надо чтобы обратно разложить
        df["n_trx"] = df["amounts"].apply(count_trx)#применяем функции 
        df["total_amt"] = df["amounts"].apply(sum_amt)
        df["mean_amt"] = df["amounts"].apply(mean_amt)
        df["std_amt"] = df["amounts"].apply(std_amt)
        df["min_amt"] = df["amounts"].apply(min_amt)
        df["max_amt"] = df["amounts"].apply(max_amt)
        df["n_event_types"] = df["event_types"].apply(n_types)
        df["n_trx_last_30d"] = [count_after(a, cut30) for a in df["event_times"]]
        df["n_trx_last_90d"] = [count_after(a, cut90) for a in df["event_times"]]
        df["days_since_last_trx"] = [days_since_last(a, date) for a in df["event_times"]]

        sber_parts.append(
            df[[
                "client_id", 
                "file_no",
                "n_trx", #число транзакций
                "total_amt", #сумма
                "mean_amt", #~сумма
                "std_amt", #разброс
                "min_amt", 
                "max_amt",
                "n_event_types",#чилсло разных типов
                "n_trx_last_30d", 
                "n_trx_last_90d", 
                "days_since_last_trx",
            ]]
        )
        del df
        gc.collect() #опять память

    #одна строка = 1  клиент и 12 признаков

    if i % 1 == 0 or i == len(sber_files):
        log(f"  Сбер {i}/{len(sber_files)}, {time.perf_counter() - tf:.1f} сек")
    del parquet_file

sber = pd.concat(sber_parts, ignore_index=True)
del sber_parts
gc.collect()

log(f"Признаки  готовы- {len(sber)} клиентов, {time.perf_counter() - t:.1f} сек")

#Альфабанк ака Быдлобанк

log("Альфа   загрузка")
t = time.perf_counter()
alfa_files = sorted(ALFA_DIR.rglob("*.csv"))#теперь таблицы 
print(f"Файлов Альфы  - {len(alfa_files)}")

alfa_dfs = []
for path in  alfa_files:
    for chunk in pd.read_csv(path, sep=";", chunksize=CHUNK_SIZE):
        alfa_dfs.append(chunk)
alfa = pd.concat(alfa_dfs, ignore_index=True)
del alfa_dfs
gc.collect()

log(f"Альфабанк загружен - {len(alfa)} строк, {time.perf_counter() - t:.1f} сек")

log("Альфабанк признаки") 

t = time.perf_counter()
#теперь будет брать по последнему, то есть логика какая - найти последний продукт и отделить его от прошлых. По идее должно помочь с утечкой данных
alfa["max_rn"] = alfa.groupby("alfa_id")["rn"].transform("max") #поиск последнего 
prev = alfa[alfa["rn"] < alfa["max_rn"]].copy() #все кроме самого последнего, по ним строится поведение в прошлом
last = alfa[alfa["rn"]  == alfa["max_rn"]].copy()#последний как раз из него  беретуся данные для предсказания (?)#
#Вообще по идее это нужно чтобы модель не превращалсь просто в какую то мат формулу уже знающую ответ. Надо попробовать еще сделать пару моделей из тестовых
last = last.sort_values(["alfa_id", "rn"]).groupby("alfa_id", as_index=False).last()

last  = last[["alfa_id", "flag", "pre_loans_credit_limit"]].rename(columns={"flag": "target_flag", "pre_loans_credit_limit": "target_sum"})

n_credits =  prev.groupby("alfa_id").size().rename("n_credits")

#просрочки по кредитам , создаем флаг 1 0 и если у человека была просрочка по какому либу сроку ставим 1 иначе 0
prev["_od5"] = (prev["pre_loans5"] > 0).astype(int)#5 дней
prev["_od530"] = (prev["pre_loans530"] > 0).astype(int)#5-30
prev["_od3060"] = (prev["pre_loans3060"] > 0).astype(int)#30-60
prev["_od6090"] = (prev["pre_loans6090"] > 0).astype(int)#60-90
prev["_od90"] =  (prev["pre_loans90"] > 0).astype(int)#90+

agg_basic = prev.groupby("alfa_id").agg(
    n_od5=("_od5", "sum"), #количество кредито с просрочкой 5+  
    n_od530=("_od530", "sum"),
    n_od3060=("_od3060", "sum"),
    n_od6090=("_od6090",  "sum"),
    n_od90=("_od90", "sum"),
    total_overdue=("pre_loans_total_overdue", "sum"), #сумма всех просрочек
    total_limit=("pre_loans_credit_limit", "sum"),#лимит клиента 
    total_out=("pre_loans_outstanding", "sum"),#скика должен
    )

#Позволяет понять плохой человек или нет для банка

#средняя  стоимость кредита - в теории помогает понять характер займов
cost_pos  = prev[prev["pre_loans_credit_cost_rate"] > 0]
mean_cost = cost_pos.groupby("alfa_id")["pre_loans_credit_cost_rate"].mean().rename("mean_cost")


#месячный платеж 
#P.S.
#считаем по формуле выше затем суммиурем платежи по всем кредитам и получаем 
#Вообще по логике позволяет сопоставить траназкции по счету клиента и сколько он должен платить но связь в сетов у нас синтетическая и данные по сути случаные
#то есть понять нельзя правильно
#да и в теории есть люди которые обычно наличкой платят
#не уверен в необходимости признака в общем но оставлю 
prev["monthly_payment"] = [
    annuity(lim, rate, term)
    for lim, rate, term in  zip(prev["pre_loans_credit_limit"], prev["pre_loans_credit_cost_rate"],  prev["pre_pterm"])]
monthly_debt =  prev.groupby("alfa_id")["monthly_payment"].sum().rename("monthly_debt")


#для средних по 3 и ранее
lim_pos = prev[prev["pre_loans_credit_limit"] > 0 ].sort_values(["alfa_id", "rn"]).copy()
lim_pos["rev_rank"] =  lim_pos.groupby("alfa_id").cumcount(ascending=False) +  1




#Уровень доверия 
n_limits = lim_pos.groupby("alfa_id").size().rename("n_limits")# прошлые кредиты с лимитом в !0
mean_level  = lim_pos.groupby("alfa_id")["pre_loans_credit_limit"].mean().rename("mean_level")#средний лимит по прошлым
max_level = lim_pos.groupby("alfa_id")["pre_loans_credit_limit"].max().rename("max_level")#максимум
level_std = lim_pos.groupby("alfa_id")["pre_loans_credit_limit"].std(ddof=0).rename("level_std")
level_unique = lim_pos.groupby("alfa_id")["pre_loans_credit_limit"].nunique().rename("level_unique")
avg_last3 = lim_pos[lim_pos["rev_rank"] <= 3].groupby("alfa_id")["pre_loans_credit_limit"].mean().rename("avg_last3") #последние 3
avg_earlier = lim_pos[lim_pos["rev_rank"] >  1].groupby("alfa_id")["pre_loans_credit_limit"].mean().rename("avg_earlier")#по всем кроме ластового

prev_sorted = prev.sort_values(["alfa_id", "rn"])
last_prev_limit = prev_sorted.groupby("alfa_id")["pre_loans_credit_limit"].last().rename("last_prev_limit")#лимит последнего из прошлых (то есть не фактического последнего а предпоследнего)
n_prev =  prev_sorted.groupby("alfa_id").size().rename("n_prev")#чисоо прошлых

#корелляция. используем формулу пирсона. Тут будем определять дать клиенту больше или меньше в след раз
#встроенный метод не подошел поэтому ручками
#слишком медленно получилось очень 
#а еще возвращает ужас какой то

prev_sorted =  prev_sorted.copy() #костыль
#
prev_sorted["pos"] = prev_sorted.groupby("alfa_id").cumcount()  #pos=x
prev_sorted["pos2"] = prev_sorted["pos"] **2 #x**2
prev_sorted["pos_lim"] = prev_sorted["pos"] * prev_sorted["pre_loans_credit_limit"] #x*y 
prev_sorted["lim2"] = prev_sorted["pre_loans_credit_limit"]**2#y**2

agg_corr = prev_sorted.groupby("alfa_id").agg(
    n=("pos", "count"), #число строк 
    sum_pos=("pos", "sum"),#сумма позиций
    sum_pos2=("pos2", "sum"),
    sum_lim=("pre_loans_credit_limit", "sum"),
    sum_lim2=("lim2",  "sum"),
    sum_pos_lim=("pos_lim", "sum"),
)
#(Σ(xy) − Σx·Σy/n) / sqrt((Σx² − (Σx)²/n) × (Σy² − (Σy)²/n)) вот так это чудище выглядит. Уркал из яндекса
nn = agg_corr["n"] 
cov_n = agg_corr["sum_pos_lim"] -  agg_corr["sum_pos"] *agg_corr["sum_lim"] /nn #числитель формулы пирсона
var_pos_n = agg_corr["sum_pos2"] -agg_corr["sum_pos"]**2 / nn #числитель дисперсии x 
var_lim_n = agg_corr["sum_lim2"] - agg_corr["sum_lim"]**2/nn#числитель дисперсии x 
denom = np.sqrt(var_pos_n * var_lim_n)#корень 
corr_vals = np.where((nn>=2) & (denom>0), cov_n / denom, 0.0)#минимум 2 кредита и дисперсия !0
rn_corr = pd.Series(corr_vals, index=agg_corr.index, name="rn_corr")


#(1,1,2,0,5)
paym_stats_parts = []
paym_recent_parts = []

for start in range(0, len(prev), PAYM_CHUNK_SIZE):
    paym = prev.iloc[start:start + PAYM_CHUNK_SIZE][["alfa_id", "rn", "enc_paym"]].copy()
    paym["enc_paym"] = paym["enc_paym"].fillna("") #NAN
    paym["tokens"] = paym["enc_paym"].str.split(",")
    paym =  paym.explode("tokens").reset_index(drop=True)
    paym["val"] = pd.to_numeric(paym["tokens"].str.strip(), errors="coerce")
    paym = paym.dropna(subset=["val"]) 
    paym["ord"] = paym.groupby(["alfa_id", "rn"]).cumcount()
    paym["bad"]= (paym["val"] >= 2).astype(int)#1 == >2 плохо, 0 норм

    paym["val2"] = paym["val"] **2

    paym_stats_parts.append(
        paym.groupby("alfa_id").agg(
            paym_n=("val", "count"),
            paym_sum=("val", "sum"),
            paym_sum2=("val2", "sum"),
            paym_min=("val", "min"),
            paym_max=("val", "max"),
            paym_bad=("bad", "sum"),
        )
    )

    paym_sorted = paym.sort_values(["alfa_id", "rn", "ord"],ascending=[True, False, False]).copy()
    paym_sorted["rev_rank"] = paym_sorted.groupby("alfa_id").cumcount() + 1
    recent = paym_sorted[paym_sorted["rev_rank"] <= 3]
    paym_recent_parts.append(recent[["alfa_id", "rn", "ord", "val", "bad"]])

    del paym, paym_sorted, recent
    gc.collect()

paym_stats = pd.concat(paym_stats_parts)
paym_stats = paym_stats.groupby(level=0).agg(
    paym_n=("paym_n", "sum"),
    paym_sum=("paym_sum", "sum"),
    paym_sum2=("paym_sum2", "sum"),
    paym_min=("paym_min", "min"),
    paym_max=("paym_max", "max"),
    paym_bad=("paym_bad", "sum"),
)

paym_all = pd.DataFrame(index=paym_stats.index)
paym_all["paym_mean"] = paym_stats["paym_sum"] / paym_stats["paym_n"]
paym_all["paym_max"] = paym_stats["paym_max"]
paym_all["paym_min"] = paym_stats["paym_min"]
paym_all["paym_ever_bad"] = paym_stats["paym_bad"] /  paym_stats["paym_n"]

paym_std = np.sqrt((paym_stats["paym_sum2"] / paym_stats["paym_n"] - paym_all["paym_mean"]**2).clip(lower=0)).rename("paym_std")

#последний станет первым
#пытаемся по 3 последним понять настоящее поведение клиента в данный момент
paym_sorted = pd.concat(paym_recent_parts, ignore_index=True)
paym_sorted = paym_sorted.sort_values(["alfa_id", "rn", "ord"],ascending=[True, False, False]).copy()
paym_sorted["rev_rank"] = paym_sorted.groupby("alfa_id").cumcount() + 1
recent = paym_sorted[paym_sorted["rev_rank"] <=3]
paym_recent  = recent.groupby("alfa_id").agg(paym_last3_mean=("val", "mean"),paym_recent_bad=("bad", "mean"),)

del paym_stats_parts, paym_recent_parts, paym_stats, paym_sorted, recent
gc.collect()

agg_all = pd.concat(
    [
        agg_basic, 
        mean_cost, 
        monthly_debt,
        n_limits, 
        mean_level,  
        max_level, 
        level_std, 
        level_unique,
        avg_last3, 
        avg_earlier, 
        last_prev_limit, 
        n_prev, 
        rn_corr,
        paym_all, 
        paym_std, 
        paym_recent,
        ],
    axis=1, 
)

#итоговая таблица
#будем мержить только тех из кого собрать хоть что то можно
alfa_feat =  n_credits[n_credits>= 2].to_frame().reset_index()
alfa_feat =  alfa_feat.merge(last,  on="alfa_id", how="left")
alfa_feat = alfa_feat.merge(agg_all.reset_index(),on="alfa_id", how="left")

fill_cols = [
    "n_od5", 
    "n_od530",  #просрочки 5 - 30 дней
    "n_od3060", #30-60
    "n_od6090", #60-90
    "n_od90",#90+
    "total_overdue", #cколько просрочек всего  
    "total_limit", #общая сумма кредитных лимитов
    "total_out", #общая сумма остатков  долгов
    "mean_cost", #средняя полная стоимость кредита
    "monthly_debt", #сумма платежей
    "n_limits", 
    "mean_level", #~уровень лимита
    "max_level", #макс урвоень лимита
    "level_std", #разброс лимитов
    "level_unique",
    "avg_last3", # средний по последним трем
    "avg_earlier",  # средний по последним кроме самого последнего
    "last_prev_limit", #лимит ластового
    "n_prev",  #количество прошлых кредитов
    "rn_corr",#кор
    "paym_mean", #статус платежа в среднем, если 1 = то всегда платит вовремя
    "paym_max", #худщий статус за всё времся 
    "paym_min", #лучший статус за всё времся 
    "paym_std", #отклонение от платежа, если 0 = всегда платит одинаково
    "paym_ever_bad",    #доля плохого за всё время
    "paym_last3_mean", #средний статус за 3 месяца 
    "paym_recent_bad",
]
for col in fill_cols:
    alfa_feat[col] = alfa_feat[col].fillna(0)# костыльн на всякий
#костыли любимые
alfa_feat["util"] = (alfa_feat["total_out"]/alfa_feat["total_limit"]).where(alfa_feat["total_limit"]>0,    0)

alfa_feat["level_trend"] = (alfa_feat["avg_last3"] - alfa_feat["mean_level"]).where(alfa_feat["n_limits"] >= 3,   0)

alfa_feat["level_diff_last"] = (alfa_feat["last_prev_limit"] -alfa_feat["avg_earlier"]).where((alfa_feat["n_prev"] >= 2) &(alfa_feat["n_limits"]>= 0),0,)

alfa_feat["paym_trend"] = alfa_feat["paym_last3_mean"] - alfa_feat["paym_mean"]
#обрезаем
alfa_feat["target_flag"] = alfa_feat["target_flag"].fillna(0).astype(int)
alfa_feat["target_sum"] = alfa_feat["target_sum"].fillna(0).astype(float)

alfa_cols = [
    "alfa_id",
    "n_credits", #сколько всего кредитов
    "n_od5", #сколько просрочек было до 5 дней
    "n_od530", #от 5 до 30
    "n_od3060", #30-60
    "n_od6090", #60-90
    "n_od90",#90+
    "total_overdue", #общая сумма всех просрочек
    "total_limit",  #общая сумма кредитных лимитов
    "total_out",  #общая сумма остатков  долгов
    "util", #закредитованность , 0 = нет долга
    "mean_cost", #средняя стоимость кредитов по прошлым с !0 ставкой
    "monthly_debt",#сумма  ежемесячных аннуитетных платежей по прошлым кредитам
    "paym_mean", #средний статус платежа за всё время, 1 = вовремя, 2-5 - просрочка
    "paym_max", #худший статус за всё время то есть если было 1 то все окей, если было 5 - значит была просрочка 90+ дней
    "paym_min", #лучший статус
    "paym_std", #стандартное отклонение статусов  платежа
    "paym_last3_mean", #статус за 3 месяца
    "paym_trend",#
    "paym_recent_bad", 
    "paym_ever_bad",
    "mean_level", #средний уровень лимита по прошлым,чем выше тем больше денег
    "max_level", #максимальный уровень
    "level_std", #разброс урвоней
    "level_unique", 
    "level_trend",
    "level_diff_last", 
    "rn_corr", 
    "target_flag", #дефолт по последнему, 0 = платил или закрыл, 1 =дефолт
    "target_sum",#уровень лимита последнего кредита
]
alfa_feat = alfa_feat[alfa_cols]

log(f"Признаки Альфабанка готовы  {len(alfa_feat)} клиентов, {time.perf_counter() - t:.1f} сек")

#искусственная биекция
#умное слово, зачем то
#Будем использовать логику один к одному то есть у нас как бы в датасете данные вообще не связанные. Мы будем их просто склеивать
#То есть 1 случайный клиент будет склеен с 1 случайным клиентом из альфабанка и таким образом получим нашего ~~инвалида~~ клиента
#у альфабанка клиентов около 2млн с чем то в сбере 1.4млн примерно,как только кончатся клиента сбера стопимся
log("Биекция")
t = time.perf_counter()

sber = sber.sample(frac=1, random_state=42).reset_index(drop=True) #пвседослучаный порядок 
sber["pair_no"] = np.arange(1, len(sber) + 1)


alfa_feat = alfa_feat.sample(frac=1, random_state=43).reset_index(drop=True)#пвседослучаный порядок 
alfa_feat["pair_no"] = np.arange(1, len(alfa_feat) + 1)
#в целом всё?
paired = min(len(sber), len(alfa_feat))
log(f"Склеилось  {paired} пар, {time.perf_counter() - t:.1f} сек")

log("Слияние и сохранение")
t = time.perf_counter()

merged = sber[sber["pair_no"] <= paired].merge(
    alfa_feat[alfa_feat["pair_no"] <= paired],
    on="pair_no",
    how="inner",
)

out_cols = [
    "client_id", #id клиента Сбера
    "n_trx", # число транзакций
    "total_amt",  #сумма всего
    "mean_amt",#~средняя сумма
    "std_amt", # разброс сумм 
    "min_amt",
    "max_amt",
    "n_event_types",#число разных типов транзакций у клиента
    "n_trx_last_30d", #количество траназкций за последние 30 дней
    "n_trx_last_90d", #количество траназкций за последние 90 дней
    "days_since_last_trx", #сколько прошлого до date
    "n_credits", #сколько всего кредитов у клиента 
    "n_od5", #до 5
    "n_od530",#5-30
    "n_od3060", #30-60
    "n_od6090", #60-90
    "n_od90",#90+
    "total_overdue", # сумма всех просрочек
    "total_limit", #сумма кредитных лимитов
    "total_out", #общая сумма остатков долга 
    "util", #закредитованность
    "mean_cost", 
    "monthly_debt",#сумма ежемесячных  платежей
    "paym_mean", #средний статус платежа 
    "paym_max", #худший статус 
    "paym_min",  #лучший статус 
    "paym_std", 
    "paym_last3_mean", 
    "paym_trend",
    "paym_recent_bad", 
    "paym_ever_bad",
    "mean_level", 
    "max_level", 
    "level_std", 
    "level_unique", 
    "level_trend",
    "level_diff_last", 
    "rn_corr", 
    "target_flag", 
    "target_sum",
]

saved = 0
for file_no, group in merged.groupby("file_no"):
    stem = sber_files[int(file_no) - 1].stem
    out_name = f"part_{int(file_no):05d}_{stem}.parquet"
    group[out_cols].to_parquet(OUT_DIR / out_name, index=False)
    saved += 1

log(f"Сохранено {saved} файлов, {time.perf_counter() - t:.1f} сек")
log(f"ОБЩЕЕ ВРЕМЯ: {time.perf_counter() - t_start:.1f} сек")
