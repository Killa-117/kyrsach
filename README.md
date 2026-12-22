Для корректной работы python скриптов,  перед началом работы необходимо  выполнить команд

python -m pip install -r requirements.txt

Для корректной работы sql скриптов необходимо установить Ubuntu 22.04, Apache MADlib, parquet_fdw,file_fdw

Для корректной работы обоих типов скриптов нужно установить все датасеты, доступные по ссылкам в папках установки
```
kyrsach
├── alfa/
│   └── alfta.txt
├── sber_for_sql_parquet/
│   └── sber.txt
├── python/
│   ├── lern.py
│   ├── python_pred.py
│   ├── time/
│   │   ├── time_python_lern.txt
│   │   └── times.txt
│   └── python_merge/
│       └── merge.txt
├── sql/
│   ├── lern.sql
│   ├── sql_pred.sql
│   └── time/
│       ├── sql_time_v2.txt
│       └── time_sql_lern.txt
└── requirements.txt
```
