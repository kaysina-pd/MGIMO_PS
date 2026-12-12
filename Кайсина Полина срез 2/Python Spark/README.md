# Spark MLlib

Выполнила Кайсина Полина. Код пяти упражнений находится в `main.py`, расчётные значения — в `results`, пояснения — в `ОТЧЁТ.md`.

Для запуска при установленном Docker:

```powershell
docker build -t spark-ml-lesson .
docker run --rm --mount "type=bind,source=${PWD},target=/work" spark-ml-lesson
```

В исходных заданиях установлено `seed=42`; полученные результаты зависят от набора и версии Spark.
