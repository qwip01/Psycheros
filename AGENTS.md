## Работа с базой данных SQLite (`.psycheros/psycheros.db`)
- **НИКОГДА** не используй инструмент `read` для файлов `.db`, `.sqlite` или `.sqlite3` — это бинарные файлы, попытка их прочитать сломает контекст.
- Для чтения схемы и данных используй инструмент `bash` с Python или `sqlite3`:
  - Посмотреть список таблиц: `python -c "import sqlite3; con = sqlite3.connect('.psycheros/psycheros.db'); print(con.execute(\"SELECT name, sql FROM sqlite_master WHERE type='table'\").fetchall())"`
  - Выполнить SELECT-запрос: `python -c "import sqlite3; con = sqlite3.connect('.psycheros/psycheros.db'); print(con.execute('SELECT * FROM workspace_sessions LIMIT 10').fetchall())"`
