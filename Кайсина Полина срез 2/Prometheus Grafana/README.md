# Лабораторная работа: мониторинг

Выполнила Кайсина Полина. Инструкции, метрики, снимки и ответы приведены в `ОТЧЁТ.md`.

```powershell
docker compose -p kaisina-monitoring up -d --build
docker compose -p kaisina-monitoring ps
```

Адреса на компьютере: метрики — http://localhost:18000/metrics, Prometheus — http://localhost:19090, Grafana — http://localhost:13000. Логин и пароль учебной Grafana: `admin` / `admin`. Сервисы слушают только localhost.

Остановка без удаления томов: `docker compose -p kaisina-monitoring down`.
