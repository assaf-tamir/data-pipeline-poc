# מיפוי תחבורה ציבורית ואיומי סייבר עם Kafka ו־Kibana

פרויקט גמר במסלול Cloud Big Data Engineer ב־Naya College

הפרויקט משווה בין שני אבות־טיפוס לעיבוד נתונים גיאוגרפיים — מיקומי אוטובוסים בישראל מ־OpenBus ואינדיקטורים לאיומי סייבר מ־ThreatFox. אפשר להריץ כל מסלול בנפרד או את שניהם יחד.

בכל הרצה, סקריפט Python מושך נתונים מה־API, מעשיר אותם ושולח אותם ל־Kafka. צרכן משותף קורא את ההודעות וכותב אותן ל־Elasticsearch. את התוצאות אפשר לחקור ב־Kibana.

[להוראות ההרצה](#quick-start) · [להשוואת המסלולים](#comparison) · [לארכיטקטורת היעד](#architecture)

## צילומי מסך מסביבת הפיתוח

### מפת איומי סייבר בעולם

הנקודות מציגות מיקומים משוערים של כתובות IP שהופיעו ב־ThreatFox. הצבע מציין את רמת החומרה שחושבה לפי ציון הביטחון בדיווח, וגודל העיגולים משקף את מספר הרשומות באזור.

![Global Cyber Threat Radar](docs/images/cyber_map.png)

### מפת אוטובוסים בישראל

כל נקודה מייצגת דיווח מיקום מ־OpenBus. הצבע מציין את סיווג המהירות. בצילום מוצגים גם פרטי קו 96 של נתיב אקספרס ומהירותו בעת הדיווח.

![Israel Live Buses Map](docs/images/buses_map.png)

### ניטור ההודעות ב־Kafka UI

בזמן הצילום היו ב־Kafka ‏150 הודעות תחבורה ו־104 הודעות סייבר. המספרים משתנים מהרצה להרצה.

![Kafka UI – cyber.threats and transit.buses](docs/images/kafka_ui.png)

<a id="quick-start"></a>

## איך להריץ את האב-טיפוס (Quick Start)

### דרישות מקדימות

- Docker Desktop מותקן ורץ עם Docker Compose.
- Python 3.10 ומעלה.
- חיבור לאינטרנט למשיכת נתונים מהמקורות החיצוניים.
- מפתח חינמי מ־[auth.abuse.ch](https://auth.abuse.ch/) **רק עבור מסלול הסייבר**. אפשר להתחיל עם מסלול התחבורה ללא מפתח.

### הרצה בפקודה אחת (מומלץ)

כל הצינור רץ ב־Docker, כולל ה־Producers והצרכנים. לא צריך Python במחשב המקומי.

```shell
docker compose up -d --build                    # מסלול התחבורה
docker compose --profile cyber up -d --build    # גם מסלול הסייבר (דורש ABUSECH_AUTH_KEY ב־.env)
```

| שירות | תפקיד |
| --- | --- |
| `kafka`, `kafka-ui`, `elasticsearch`, `kibana` | תשתית |
| `setup` | חד־פעמי: יוצר את האינדקסים, את תצוגות הנתונים ואת שתי המפות ב־Kibana ומסתיים |
| `bus-producer` | מושך מ־OpenBus כל 60 שניות (`BUS_INTERVAL_SEC`, `BUS_LIMIT`) |
| `cyber-producer` | מושך מ־ThreatFox כל 15 דקות (`CYBER_INTERVAL_SEC`), רק עם `--profile cyber` |
| `es-sink` | Kafka → Elasticsearch, עבור המפות החיות |
| `landing-sink` | Kafka → `data/landing/` כקובצי NDJSON גולמיים, הקלט של שכבת ה־Batch/Bronze |

אחרי כדקה המפות זמינות ב־[Kibana → Maps](http://localhost:5601/app/maps): `Israel Live Buses Map` ו־`POC - Global Cyber Radar`. בדיקת מצב: `docker compose ps`, לוגים: `docker compose logs -f bus-producer es-sink`.

אם פורט 8080 תפוס (למשל על ידי Airflow מקומי), הגדירו ב־`.env` את `KAFKA_UI_PORT=8090`.

### הרצה ידנית (לפיתוח)

הריצו את הפקודות מתיקיית השורש של הפרויקט, שבה נמצא `docker-compose.yml`. כאן שירותי התשתית רצים ב־Docker וסקריפטי Python רצים במחשב המקומי. כדי שהם לא יתנגשו בשירותי הצינור שב־Docker, הפעילו רק את התשתית: `docker compose up -d kafka kafka-ui elasticsearch kibana`.

1. **הקמת סביבה וירטואלית והתקנת תלויות**

   ```bash
   python -m venv .venv
   ```

   הפעילו את הסביבה לפי מערכת ההפעלה.

   **Windows PowerShell**

   ```powershell
   .\.venv\Scripts\Activate.ps1
   ```

   **macOS / Linux**

   ```bash
   source .venv/bin/activate
   ```

   לאחר ההפעלה התקינו את התלויות.

   ```bash
   python -m pip install -r requirements.txt
   ```

2. **הגדרת משתני סביבה למסלול הסייבר**

   העתיקו את [`.env.example`](.env.example) לקובץ `.env` בשורש הפרויקט. אם כבר קיים קובץ `.env`, ערכו אותו בלי לדרוס את שאר ההגדרות. החליפו את ערך הדוגמה במפתח שקיבלתם רק בקובץ `.env`.

   ```dotenv
   ABUSECH_AUTH_KEY=your_free_abusech_auth_key_here
   ```

   אם אתם מריצים רק את מסלול התחבורה, דלגו על שלב זה.

3. **הפעלת תשתיות Docker (Kafka, Kafka UI, Elasticsearch, Kibana)**

   ```shell
   docker compose up -d
   ```

   המתינו כ־30–45 שניות לעליית השירותים. האתחול הראשון עשוי להימשך יותר זמן. בדקו באמצעות `docker compose ps` שארבעת השירותים פועלים. לפני שתמשיכו, ודאו ש־[Elasticsearch](http://localhost:9200) מחזיר תשובת JSON ושהאשכול `local-poc` זמין ב־[Kafka UI](http://localhost:8080).

4. **יצירת האינדקסים והמיפוי הגיאוגרפי (`geo_point`) ב־Elasticsearch**

   ```shell
   python setup_es.py
   ```

   הסקריפט יוצר את שני האינדקסים ומגדיר את `location` כ־`geo_point` להצגה במפה. הודעת `[SKIP]` מציינת שהאינדקס כבר קיים והמיפוי שלו נשאר ללא שינוי.

5. **הזרמת נתונים ל־Kafka והעברתם ל־Elasticsearch**

   להרצת שני המסלולים, הריצו את הפקודות לפי הסדר. למסלול אחד בלבד, דלגו על פקודת ה־Producer של המסלול השני. **בכל מקרה הריצו את הפקודה האחרונה** כדי להעביר את ההודעות ל־Elasticsearch.

   ```shell
   python -m poc_transit.bus_producer
   python -m poc_cyber.cyber_producer
   python es_consumer.py
   ```

   ה־Producers מורצים כמודולים (`python -m`) כדי שיוכלו לייבא את ההגדרות המשותפות מ־`common/`.

   כל Producer מבצע משיכה אחת ומסיים. בשורת `[OK] Produced` מופיע מספר האירועים שנשלחו. הצרכן מאזין לשני הנושאים עד לעצירה ב־`Ctrl+C`. כדי לטעון נתונים נוספים בזמן שהוא פועל, פתחו מסוף נוסף בשורש הפרויקט, הפעילו בו את הסביבה הווירטואלית והריצו שוב את ה־Producer הרצוי.

6. **צפייה בממשקים**

   - **Kafka UI** — [http://localhost:8080](http://localhost:8080). פתחו את `Topics` ובדקו שהגיעו הודעות ל־`transit.buses` או ל־`cyber.threats`, בהתאם למסלול שהרצתם.
   - **Elasticsearch** — [http://localhost:9200/_cat/indices?v](http://localhost:9200/_cat/indices?v). לאחר הודעת `Committed` בצרכן בדקו את עמודת `docs.count`. הודעות שלא ניתן לאנדקס (JSON שבור, מזהה חסר, שגיאת מיפוי) לא עוצרות את הצרכן ונשלחות לנושא `pipeline.dlq` יחד עם סיבת הכישלון. אם הרצתם מסלול אחד בלבד, האינדקס השני יכול להישאר ריק.
   - **Kibana** — [http://localhost:5601/app/maps](http://localhost:5601/app/maps). הריצו פעם אחת `python setup_kibana.py` (בהרצה ב־Docker השירות `setup` עושה זאת לבד). הסקריפט יוצר את תצוגות הנתונים ואת שתי המפות כקוד: `Israel Live Buses Map` עם צבע לפי `traffic_status`, ו־`POC - Global Cyber Radar` עם צבע לפי `severity` ושכבת Clusters. אין צורך ליצור מפות ידנית.

### אמינות הצרכן

- **At-least-once:** ה־commit האוטומטי של Kafka כבוי. ה־offsets נשמרים רק אחרי ש־Elasticsearch קיבל את כל ה־batch. אם התהליך נופל לפני ה־commit, ההודעות נקראות שוב, ומזהי המסמך הקבועים הופכים את הקריאה החוזרת לעדכון ולא לכפילות.
- **ניסיונות חוזרים:** שגיאות רשת, 429 ו־5xx מנוסים שוב עם backoff. אם Elasticsearch לא זמין, הצרכן נעצר בלי לבצע commit, כך ששום הודעה לא הולכת לאיבוד.
- **Dead-letter queue:** הודעה פגומה נשלחת ל־`pipeline.dlq` במקום להפיל את הצרכן או להיעלם בשקט.
- **Producers:** `enable.idempotence` ו־`acks=all`, ספירת אישורי מסירה מהברוקר, וניסיונות חוזרים לקריאות ה־API.

כל ההגדרות (כתובות, נושאים, גודל batch) נקראות ממשתני סביבה או מ־`.env`. ראו [`.env.example`](.env.example) ו־[`common/config.py`](common/config.py).

### בדיקות ואיכות קוד

הפרויקט מנוהל גם עם [uv](https://docs.astral.sh/uv/) (`pyproject.toml`). בדיקות היחידה לא צריכות Docker או רשת.

```shell
uv sync
uv run pytest            # בדיקות יחידה
uv run ruff check .      # lint
uv run ruff format .     # עיצוב קוד
uv run pre-commit install   # הפעלת הבדיקות לפני כל commit (פעם אחת)
```

GitHub Actions ([`ci.yml`](.github/workflows/ci.yml)) מריץ lint, עיצוב, בדיקות ואימות של `docker-compose.yml` על כל Pull Request.

### עצירה

עצרו את הצרכן באמצעות `Ctrl+C` ואז עצרו את השירותים.

```bash
docker compose stop
```

## 1. מה ממומש באב־הטיפוס

| מסלול | נושא ב־Kafka | מפתח ההודעה | אינדקס ב־Elasticsearch | מזהה המסמך |
| --- | --- | --- | --- | --- |
| תחבורה | `transit.buses` | `vehicle_id` | `poc-transit-buses` | שילוב של `vehicle_id` ו־`timestamp` |
| סייבר | `cyber.threats` | `attacker_ip` | `poc-cyber-threats` | `ioc_id` |

- **תחבורה** — [`bus_producer.py`](poc_transit/bus_producer.py) מבקש מ־OpenBus עד 150 דיווחי מיקום מחלון של 15 דקות שמסתיים חמש דקות לפני ההרצה. הוא משלים פרטי קו מ־GTFS ושמות מפעילים ממילון מקומי, ומדלג על רשומות ללא קואורדינטות. `traffic_status` נגזר מהמהירות בלבד. מהירות אפס או חסרה מסווגת כ־`STOPPED`, מהירות חיובית מתחת ל־15 כ־`CONGESTED` ומהירות של 15 ומעלה כ־`FLOWING`.
- **סייבר** — [`cyber_producer.py`](poc_cyber/cyber_producer.py) מבקש מ־ThreatFox אינדיקטורים מהיממה האחרונה, ומחלץ כתובות IP מעד 150 רשומות מסוג `ip:port`, `url` או `domain`. הוא שולח עד 100 כתובות ייחודיות ל־ip-api.com ומפרסם רק רשומות שעבורן התקבל מידע גיאוגרפי. השדה `severity` מקבל `HIGH` כשציון הביטחון הוא 85 ומעלה ו־`MEDIUM` אחרת. הסימון `is_cdn_proxy` מבוסס על מילות מפתח בשם ספק האינטרנט.
- **כתיבה משותפת** — [`es_consumer.py`](es_consumer.py) שולח בקשת Bulk כשהצטברו 50 הודעות או כשחלפו כשתי שניות ויש הודעות ממתינות. כתיבה חוזרת עם אותו מזהה מעדכנת את המסמך הקיים, ולכן מספר המסמכים עשוי להיות קטן ממספר ההודעות שנשלחו.
- **Landing zone** — [`landing_consumer.py`](landing_consumer.py) שומר כל הודעה כפי שהגיעה לקובץ NDJSON תחת `data/landing/topic=<topic>/dt=<date>/hour=<hour>/`, בקבוצת צרכנים נפרדת מזו של Elasticsearch. הכתיבה אטומית וה־offsets נשמרים רק אחריה, כך ששכבת ה־Bronze תוכל להיבנות מחדש מההיסטוריה הגולמית.
- **חקר נתונים** — הסקריפטים `explore_*.py` ו־`enrich_*.py` בשתי תיקיות המסלולים שומרים דוגמאות JSON מקומיות. אפשר להריץ אותם בנפרד, והם אינם נדרשים להפעלת צינור הנתונים.

<a id="comparison"></a>

## 2. השוואת המסלולים ובחירת נושא לפרויקט הגמר

| קריטריון | תחבורה ציבורית בישראל (OpenBus) | מיפוי איומי סייבר (ThreatFox) |
| --- | --- | --- |
| מה אפשר להציג כיום | מיקומי אוטובוסים לפי קו, מפעיל ומהירות | מיקומי כתובות IP לפי מדינה, ספק, משפחת נוזקה וציון ביטחון |
| מגבלות הפרשנות | מהירות נמוכה עשויה לשקף עצירה בתחנה. זיהוי עומסים דורש השוואה לאורך זמן. | המיקום מתייחס לכתובת ה־IP ועשוי לייצג שרת תיווך. אי אפשר להסיק ממנו היכן נמצא התוקף. |
| כיווני הרחבה | השוואת נסיעות בפועל ללוחות זמנים, מדידת איחורים ואיתור נסיעות חסרות | מעקב אחר שינויים בתפוצת אינדיקטורים לפי מדינה וספק לאורך זמן |

השלב הבא הוא לבחור עם השותף והמרצה מסלול אחד להרחבה. התכנון ומפת הדרכים להלן מתייחסים לפרויקט הגמר.

---

<a id="architecture"></a>

## 3. ארכיטקטורת היעד המלאה (Target Architecture)
בשלב הבא מתוכנן לשלב עיבוד רציף (Streaming) ועיבוד באצוות (Batch) בסביבת Docker Compose מקומית על מחשב עם 32GB RAM. כיום [קובץ ה־Compose](docker-compose.yml) מפעיל את Kafka במצב KRaft, את Kafka UI, את Elasticsearch ואת Kibana. שאר שירותי התרשים מתוכננים להמשך.

```mermaid
flowchart LR
    API[Real-Time & Batch APIs] --> Prod[Python Kafka Producer]
    API --> AF[Apache Airflow DAGs]

    subgraph streaming["Streaming Path"]
        Prod --> Kafka[(Apache Kafka)]
        Kafka --> UI[Kafka UI]
        Kafka --> SparkS[Spark Structured Streaming]
        SparkS --> ES[(Elasticsearch)]
        ES --> Kibana[Kibana Live Maps & Dashboards]
    end

    subgraph batch["Batch Path & Storage"]
        AF --> Mongo[(MongoDB - NoSQL Raw JSON)]
        Mongo --> SparkB[PySpark Batch ETL]
        SparkB --> MinIO[(MinIO / S3 - Partitioned Parquet)]
        SparkB --> PG[(PostgreSQL - DWH Star Schema)]
    end
```

### רכיבים בארכיטקטורת היעד
* **Ingestion & Streaming:** Python, Apache Kafka (KRaft), Kafka UI.
* **Distributed Processing:** Apache Spark (PySpark — Batch ETL & Structured Streaming).
* **Orchestration:** Apache Airflow (תזמון משימות ETL יומיות/שעתיות).
* **NoSQL Database:** MongoDB (שמירת מסמכי JSON גולמיים וחצי-מובנים).
* **Data Lake (Partitioned Storage):** MinIO (תואם AWS S3, שמירת קבצי Parquet מחולקים לפי תאריך ומפעיל/מדינה).
* **Relational Data Warehouse:** PostgreSQL (סכמת כוכב — Fact & Dimension Tables לאנליטיקה).
* **Search, Visualization & Logs (Bonus):** Elasticsearch + Kibana.

---

## 4. מפת דרכים מפורטת לביצוע (Project Roadmap)

### שלב 1: חקר נתונים ואב-טיפוס (POC)
- [x] הקמת מבנה פרויקט, סביבה וירטואלית (`.venv`) ואבטחת מפתחות (`.env`, `.gitignore`).
- [x] חיבור ל-APIs, ניקוי והעשרה (`enrich_bus.py`, `enrich_cyber.py`).
- [x] הקמת `docker-compose.yml` ראשוני (Kafka, Kafka UI, Elasticsearch, Kibana).
- [x] טעינת נתונים מקצה לקצה באמצעות Bulk API ומזהי מסמכים קבועים, ובניית מפות ב־Kibana בסביבת הפיתוח.
- [ ] **אבן דרך:** אישור הנושא הנבחר מול השותף והמרצה.

### שלב 2: הרחבת התשתיות ב-Docker Compose
- [ ] הוספת שירותי **MongoDB**, **PostgreSQL**, **MinIO**, **Apache Spark** (Master + Worker) ו-**Apache Airflow** ל-`docker-compose.yml`.
- [ ] הגדרת Volumes קבועים, רשת פנימית משותפת ומשתני סביבה ב-`.env`.
- [ ] יצירת Buckets ב-MinIO (`raw-zone`, `processed-parquet`).

### שלב 3: שדרוג ערוץ ה-Streaming ל-Spark
- [ ] החלפת ה-Consumer הפייתוני (`es_consumer.py`) ב-**Spark Structured Streaming** הקורא ישירות מ-Kafka.
- [ ] ביצוע אגרגציות בחלונות זמן (Windowing) ב-Spark (למשל: מהירות ממוצעת לקו ב-5 דקות האחרונות / מספר אינדיקטורים חדשים למדינה בשעה).
- [ ] כתיבת תוצאות הזמן-אמת ל-**Elasticsearch**.

### שלב 4: בניית ערוץ ה-Batch והאחסון (MongoDB $\rightarrow$ Spark $\rightarrow$ MinIO & PostgreSQL)
- [ ] כתיבת סקריפט קליטה ששומר את ה-JSON הגולמי ב-**MongoDB** (לשמירה על גמישות הסכימה).
- [ ] כתיבת עבודת **PySpark Batch ETL** שטוענת מ-MongoDB, מנקה ומעשירה את הנתונים:
  - שומרת היסטוריה בפורמט **Parquet מחולק למחיצות (Partitioned)** ב-**MinIO** (למשל: `year/month/day/operator_id` או `country_code`).
  - טוענת טבלאות **Star Schema** לתוך **PostgreSQL** (`Fact` + `Dimensions`).

### שלב 5: תזמון ואורקסטרציה עם Apache Airflow
- [ ] בניית **Airflow DAG** שמתזמן באופן אוטומטי (שעתי/יומי) את משיכת הנתונים, הפעלת ה-Spark Job ואימות איכות הנתונים (Data Quality Checks).

### שלב 6: בונוסים, תיעוד והגשה (Success Criteria)
- [ ] **בונוס 8 (ELK & Logs):** הרחבת הדשבורדים ב-Kibana ושילוב ניטור לוגים של המערכת.
- [ ] **בונוס 9 (Performance Tuning):** יצירת אינדקסים ובדיקת תוכניות ביצוע באמצעות `EXPLAIN ANALYZE` ב־PostgreSQL ו־`explain()` ב־MongoDB.
- [ ] **בונוס 10 (Security):** הגדרת Roles והרשאות גישה (Read-Only / ETL User) ב-PostgreSQL וב-MongoDB.
- [ ] הכנת דיאגרמת ארכיטקטורה סופית ומצגת הדגמה חיה בכיתה.

---

### פקודות ההעלאה ל-GitHub (תזכורת מהירה)

להעלאה ראשונה, צרו מאגר ריק ב־GitHub ובחרו באפשרות **Private**. פתחו את PowerShell בתיקיית הפרויקט.

```powershell
Set-Location 'C:\data-pipeline-poc'
git init
git status
```

ודאו שהרשימה אינה כוללת את `.env`, את תיקיות הסביבה הווירטואלית (`.venv/`, `.venv-1/`) או קובצי דגימה (`*.json`). אם אחד מהם מופיע, עדכנו את `.gitignore` ובדקו שוב. הקובץ `.env.example` אמור להופיע עם ערך לדוגמה בלבד.

```powershell
git add .
git diff --cached --name-only
```

עברו על רשימת הקבצים המיועדים ל־commit. אם הרשימה תקינה, החליפו את `<USERNAME>` ואת `<REPO_NAME>` בשם המשתמש או הארגון ובשם המאגר ב־GitHub, כולל הסרת הסוגריים הזוויתיים, והריצו את הפקודות הבאות.

```powershell
git commit -m "Add dual POC (Israel Transit & Cyber Threat Radar) with Kafka and ELK"
git branch -M main
git remote add origin https://github.com/<USERNAME>/<REPO_NAME>.git
git push -u origin main
```
