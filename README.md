# ניטור תחבורה ציבורית בזמן אמת: תכנון מול ביצוע

פרויקט גמר במסלול Cloud Big Data Engineer ב־Naya College

הפרויקט עוקב אחרי אוטובוסים בישראל בזמן אמת ובודק אם הם נוסעים לפי התכנון. הנתונים מגיעים מ־OpenBus (הסדנא לידע ציבורי), שמספק גם את לוח הזמנים המתוכנן (GTFS) וגם את הנסיעות שבוצעו בפועל (SIRI).

- **ערוץ Streaming:** מיקומי האוטובוסים עוברים דרך Kafka אל Elasticsearch ומוצגים על מפה חיה ב־Kibana. Spark Structured Streaming מחשב כל 5 דקות את המהירות הממוצעת של כל קו.
- **ערוץ Batch:** DAG יומי ב־Airflow אוסף את התכנון ואת הביצוע ל־MongoDB. PySpark מנקה ומחבר ביניהם, שומר Parquet ב־MinIO וטוען Star Schema ל־PostgreSQL. התוצאה: אילו נסיעות מתוכננות לא יצאו, ובכמה הנסיעות ארכו יותר מהמתוכנן, לפי קו ומפעיל.

בשלב ה־POC נבנה גם מסלול נוסף, מכ"ם איומי סייבר (ThreatFox), שזמין בערוץ ה־Streaming (`--profile cyber`).

[להוראות ההרצה](#quick-start) · [להשוואת המסלולים](#comparison) · [לארכיטקטורה](#architecture)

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
bash scripts/test_spark.sh  # בדיקות טרנספורמציות Spark בתוך אימג' ה־Spark (Python 3.10 + Java 17)
uv run ruff check .      # lint
uv run ruff format .     # עיצוב קוד
uv run pre-commit install   # הפעלת הבדיקות לפני כל commit (פעם אחת)
```

GitHub Actions ([`ci.yml`](.github/workflows/ci.yml)) מריץ על כל Pull Request את ה־lint, בדיקת העיצוב, הבדיקות ואימות של `docker-compose.yml`, ובנוסף את בדיקות ה־Spark ב־job נפרד עם Java 17.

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

המשך הפרויקט נבנה במסלול **התחבורה הציבורית**: לא נדרש מפתח API, יש מודל נתונים טבעי (קווים, מפעילים, זמן), ו־OpenBus מספק גם את התכנון (GTFS) וגם את הביצוע בפועל (SIRI), כך שאפשר לבנות ניתוח Batch אמיתי ולא רק מפה חיה. מסלול הסייבר נשאר זמין בשכבת ה־Streaming (`--profile cyber`). הבחירה ממתינה לאישור המרצה.

---

<a id="architecture"></a>

## 3. הארכיטקטורה המלאה (ממומשת)

כל רכיבי ארכיטקטורת היעד ממומשים ורצים מקומית ב־Docker Compose. הפרויקט ממשיך במסלול התחבורה הציבורית, ונבנה בו ניתוח של **תכנון מול ביצוע**: נסיעות שתוכננו ב־GTFS והשוואתן לנסיעות שבוצעו בפועל לפי SIRI.

```mermaid
flowchart LR
    subgraph sources["OpenBus Stride API"]
        SIRI[SIRI vehicle locations]
        PLAN[GTFS rides + routes = plan]
        ACT[SIRI rides = actual]
    end

    subgraph streaming["Streaming path"]
        Prod[bus-producer<br/>every 60s] --> Kafka[(Kafka KRaft<br/>transit.buses)]
        Kafka --> ESsink[es-sink<br/>at-least-once + DLQ]
        Kafka --> SparkS[Spark Structured Streaming<br/>5-min line windows]
        Kafka --> Land[landing-sink<br/>raw NDJSON]
        ESsink --> ES[(Elasticsearch)]
        SparkS --> ES
        ES --> Kibana[Kibana maps + logs]
    end

    subgraph batch["Batch path - Airflow DAG, daily"]
        Land --> Mongo[(MongoDB raw zone)]
        PLAN --> Mongo
        ACT --> Mongo
        Mongo --> SparkB[PySpark batch ETL]
        SparkB --> MinIO[(MinIO lake<br/>Parquet by date/operator)]
        SparkB --> PG[(PostgreSQL<br/>star schema)]
        PG --> DQ[data quality checks]
    end

    SIRI --> Prod
```

| שכבה | רכיב | קוד |
| --- | --- | --- |
| Ingestion | Producer ל־Kafka, שולף כל דקה | [`poc_transit/bus_producer.py`](poc_transit/bus_producer.py) |
| Streaming | צרכן Python ל־Elasticsearch עם DLQ | [`es_consumer.py`](es_consumer.py) |
| Streaming | Spark Structured Streaming: חלונות של 5 דקות לכל קו, עם watermark | [`spark_jobs/streaming_line_speed.py`](spark_jobs/streaming_line_speed.py) |
| Landing | צרכן שכותב NDJSON גולמי, הקלט של ה־Batch | [`landing_consumer.py`](landing_consumer.py) |
| Raw zone | MongoDB: נקודות GPS, נסיעות מתוכננות, נסיעות בפועל, קווים | [`batch/`](batch/) |
| Batch ETL | PySpark: Mongo ← Silver/Gold ב־MinIO ← Star Schema ב־Postgres | [`spark_jobs/batch_etl.py`](spark_jobs/batch_etl.py) |
| DWH | `dim_date`, `dim_operator`, `dim_line`, `fact_ride`, `agg_line_daily` + views | [`dwh_schema.sql`](docker/postgres/sql/dwh_schema.sql) |
| Orchestration | Airflow DAG יומי: `load_pings → extract → spark_batch_etl → data_quality` | [`dags/transit_daily_batch.py`](dags/transit_daily_batch.py) |
| Logs | לוגים של שירותי הצינור נשלחים ל־Elasticsearch (`pipeline-logs`) | [`common/es_logging.py`](common/es_logging.py) |

### הרצת שכבת ה־Batch וה־Spark

```shell
docker compose --profile batch --profile spark up -d --build
```

| ממשק | כתובת | משתמש |
| --- | --- | --- |
| Airflow | http://localhost:8088 | `admin` / `admin` |
| Spark Master UI | http://localhost:8082 | |
| MinIO Console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| PostgreSQL | `localhost:5434`, DB `transit_dwh` | `analyst_ro` (קריאה בלבד) / `etl_writer` |
| MongoDB | `localhost:27018`, DB `transit_raw` | `analyst` (קריאה בלבד) / `etl` |

ה־DAG רץ כל יום ב־03:00 שעון ישראל על היום שהסתיים. להרצה ידנית של יום מסוים: ב־Airflow לחצו **Trigger DAG w/ config** והזינו `{"service_date": "2026-12-15"}`. כל המשימות אידמפוטנטיות, כך שאפשר להריץ יום שוב בבטחה. הסיסמאות הן ערכי ברירת מחדל לפיתוח בלבד וניתנות לשינוי ב־`.env`.

דוגמה לשאילתה על התוצאות:

```sql
SELECT operator_name, planned_rides, missed_rides, missed_pct, avg_duration_delta_min
FROM dwh.v_operator_daily WHERE full_date = '2026-12-15' ORDER BY missed_pct DESC;
```

ההחלטות התכנוניות מתועדות ב־[NOTES.md](NOTES.md), הביצועים ב־[docs/performance.md](docs/performance.md) וההרשאות ב־[docs/security.md](docs/security.md).

---

## 4. מפת דרכים (Project Roadmap)

### שלב 1: חקר נתונים ואב-טיפוס (POC)
- [x] הקמת מבנה פרויקט, סביבה וירטואלית (`.venv`) ואבטחת מפתחות (`.env`, `.gitignore`).
- [x] חיבור ל-APIs, ניקוי והעשרה (`enrich_bus.py`, `enrich_cyber.py`).
- [x] הקמת `docker-compose.yml` ראשוני (Kafka, Kafka UI, Elasticsearch, Kibana).
- [x] טעינת נתונים מקצה לקצה באמצעות Bulk API ומזהי מסמכים קבועים, ובניית מפות ב־Kibana.
- [x] בחירת מסלול עם השותף: תחבורה ציבורית. האישור מול המרצה מופיע בשלב 7.

### שלב 2: הרחבת התשתיות ב-Docker Compose
- [x] שירותי **MongoDB**, **PostgreSQL**, **MinIO**, **Apache Spark** (Master + Worker) ו־**Apache Airflow**, בפרופילים `batch` ו־`spark`.
- [x] Volumes קבועים, רשת משותפת, healthchecks ומשתני סביבה ב־`.env`.
- [x] Bucket ב־MinIO בשם `lake`, עם האזורים `silver/` ו־`gold/` כתיקיות. האזור הגולמי (raw) נמצא ב־MongoDB לפי התכנון.

### שלב 3: Streaming ב-Spark
- [x] **Spark Structured Streaming** שקורא ישירות מ־Kafka.
- [x] אגרגציות בחלונות זמן: מספר נקודות, מהירות ממוצעת ושיעור עצירות לכל קו ב־5 דקות, עם watermark.
- [x] כתיבת התוצאות ל־**Elasticsearch** (`poc-transit-line-speed`).
- שינוי מהתכנון: הצרכן הפייתוני **לא הוחלף** אלא נשאר לאינדוקס של כל אירוע, עם DLQ ושגיאות לכל מסמך. Spark משמש למה שהוא טוב בו, אגרגציה עם state. ההסבר ב־[NOTES.md](NOTES.md).

### שלב 4: ערוץ ה-Batch והאחסון (MongoDB → Spark → MinIO & PostgreSQL)
- [x] קליטת JSON גולמי ל־**MongoDB**: נקודות GPS מה־landing zone, ותכנון, ביצוע וקווים מ־OpenBus.
- [x] **PySpark Batch ETL**: ניקוי, הסרת כפילויות, join של תכנון וביצוע וזיהוי ערכים חריגים.
  - [x] **Parquet מחולק** ב־MinIO: `silver/vehicle_pings` לפי `service_date/operator_ref`, `silver/rides` ו־`gold/agg_line_daily` לפי `service_date`.
  - [x] **Star Schema** ב־**PostgreSQL**, נטען דרך טבלאות staging ומיזוג SQL בטרנזקציה אחת.

### שלב 5: תזמון ואורקסטרציה עם Apache Airflow
- [x] **Airflow DAG** יומי: משיכת נתונים, Spark Job ובדיקות איכות נתונים (Data Quality Checks) שמכשילות את הריצה כשיש בעיה.

### שלב 6: בונוסים, תיעוד והגשה (Success Criteria)
- [x] **בונוס 8 (ELK & Logs):** לוגים של כל שירותי הצינור ב־Kibana (`pipeline-logs`), מפות כקוד ואינדקס של אגרגציות Spark.
- [x] **בונוס 9 (Performance Tuning):** אינדקסים, כולל partial index, ו־`EXPLAIN ANALYZE` ו־`explain()` עם ובלי אינדקס: [docs/performance.md](docs/performance.md).
- [x] **בונוס 10 (Security):** Roles והרשאות (קריאה בלבד / ETL) ב־PostgreSQL וב־MongoDB, נבדקו בפועל: [docs/security.md](docs/security.md).
- [x] דיאגרמת ארכיטקטורה סופית (למעלה).

### שלב 7: השלבים הבאים
- [ ] **אבן דרך:** אישור הנושא מול ניב, על בסיס הארכיטקטורה והתוצאות שלמעלה.
- [ ] **דשבורד ב־Streamlit** מעל ה־Star Schema. החיבור יהיה עם המשתמש `analyst_ro` (קריאה בלבד), ויוצגו בו מדדי היום, דירוג מפעילים, הקווים הגרועים, פילוח לפי שעה ומפה חיה מ־Elasticsearch. Kibana נשארת למפות וללוגים.
- [ ] **איחורים ברמת התחנה:** השוואה בין זמן ההגעה המתוכנן (`gtfs_ride_stops`) לזמן ההגעה בפועל (`siri_ride_stops` והנקודה הקרובה ב־GPS). זה מדד מדויק יותר מהפרש משך הנסיעה.
- [ ] **הרחבת ההיקף:** טעינת היסטוריה של כמה שבועות (backfill דרך ה־DAG) והגדלת `BATCH_MAX_LINES`, כדי שיהיו מגמות לאורך זמן.
- [ ] מצגת והדגמה חיה בכיתה: מפה חיה, DAG ב־Airflow, קבצי Parquet ב־MinIO ושאילתות על ה־Star Schema.

---

### איך עובדים על הקוד (Git workflow)

- `main` תמיד במצב שעובד. כל שינוי נעשה ב־branch נפרד ונכנס דרך **Pull Request**.
- על כל Pull Request רץ CI ([`ci.yml`](.github/workflows/ci.yml)) עם lint, עיצוב, בדיקות יחידה, בדיקות Spark ואימות של `docker-compose.yml`. ממזגים רק כשהכול ירוק.
- לפני commit מריצים `uv run pytest` ו־`uv run ruff check .`. אחרי `uv run pre-commit install` זה רץ אוטומטית.
- הקוד, ההערות וה־commits כתובים באנגלית. ה־README בעברית.
- הסודות נמצאים רק ב־`.env`, שלא נכנס ל־git. ב־`.env.example` יש רק ערכי דוגמה.
