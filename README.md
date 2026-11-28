# Практическая работа №2
## Структура репозитория
```
├── docker-compose.yml
├── drawio 			# директория со схемой архитектуры drawio
│   ├── architecture.drawio
│   └── architecture.drawio.png
├── orig			# исходные файлы, взятые из репозитория p2
│   ├── варианты.md
│   ├── задание.md
│   └── отчет.md
├── README.md
├── report.md			# отчет по выполненной работе
├── screenshots			# скриншоты выполнения
│   ├── 2026-11-28_12-49_1.png
│   ├── 2026-11-28_12-49.png
│   ├── 2026-11-28_12-50_1.png
│   ├── 2026-11-28_12-50.png
│   └── 2026-11-28_12-53.png
└── src				# python скрипты
    └── scd2_consumer.py
```
## Запуск проекта
Создаем виртуальное окружение:
```
python3 -m venv .venv && source .venv/bin/activate
```
Устанавливаем зависимости для консьюмер скрипта:
```
pip install requirements.txt
```
Разворачиваем docker compose
```
docker compose up -d
```
Запускаем консьюмера
```
python src/scd2_consumer.py
```
