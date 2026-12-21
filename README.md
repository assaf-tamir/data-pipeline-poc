# ניטור תחבורה ציבורית בזמן אמת: תכנון מול ביצוע

פרויקט גמר במסלול Cloud Big Data Engineer ב־Naya College

הפרויקט עוקב אחרי אוטובוסים בישראל בזמן אמת ובודק אם הם נוסעים לפי התכנון. הנתונים מגיעים מ־OpenBus (הסדנא לידע ציבורי), שמספק גם את לוח הזמנים המתוכנן (GTFS) וגם את הנסיעות שבוצעו בפועל (SIRI).

- **ערוץ Streaming:** מיקומי האוטובוסים עוברים דרך Kafka אל Elasticsearch ומוצגים על מפה חיה ב־Kibana. Spark Structured Streaming מחשב מהירות ממוצעת לכל קו בחלונות של 5 דקות. כברירת מחדל, הוא בודק כל 30 שניות אם יש נתונים חדשים ומעדכן את החלונות שהשתנו.
- **ערוץ Batch:** DAG יומי ב־Airflow אוסף את התכנון ואת הביצוע ל־MongoDB. PySpark מנקה ומחבר ביניהם, שומר Parquet ב־MinIO וטוען Star Schema ל־PostgreSQL. התוצאה: אילו נסיעות מתוכננות לא יצאו, בכמה הנסיעות ארכו יותר מהמתוכנן ובכמה איחרו האוטובוסים לכל תחנה, לפי קו ומפעיל.
- **דשבורד:** Streamlit בעברית מעל ה־Star Schema (משתמש קריאה בלבד `analyst_ro`) עם מדדי היום, דירוג מפעילים, איחורי תחנות על מפה, מגמות לאורך השבוע ומפה חיה מ־Elasticsearch.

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

## הרצת הפרויקט (Quick Start)

### דרישות מקדימות

- Docker Desktop מותקן ורץ עם Docker Compose.
- Python 3.10 ומעלה נדרש רק להרצה ידנית או לפיתוח מחוץ ל־Docker.
- חיבור לאינטרנט למשיכת נתונים מהמקורות החיצוניים.
- מפתח חינמי מ־[auth.abuse.ch](https://auth.abuse.ch/) **רק עבור מסלול הסייבר**. אפשר להתחיל עם מסלול התחבורה ללא מפתח.

### הרצה בפקודה אחת (מומלץ)

כל הצינור רץ ב־Docker. לא צריך Python במחשב המקומי.

בהרצה הראשונה העתיקו את [`.env.example`](.env.example) ל־`.env` בשורש הפרויקט. אם כבר קיים קובץ `.env`, הוסיפו או עדכנו בו את השורה הבאה אחרי `ABUSECH_AUTH_KEY` בלי לדרוס הגדרות אחרות.

```ini
COMPOSE_PROFILES=batch,spark${ABUSECH_AUTH_KEY:+,cyber}
```

כך יעלו גם Airflow, שכבת ה־Batch, הדשבורד ו־Spark Streaming. כדי להפעיל גם את מסלול הסייבר, הזינו ב־`ABUSECH_AUTH_KEY` מפתח מ־[abuse.ch](https://auth.abuse.ch/). ללא קובץ `.env` או הגדרת פרופילים יעלו רק שירותי הבסיס של מסלול התחבורה.

```shell
docker compose up -d
```

בדקו את המצב באמצעות `docker compose ps -a`. שירותי האתחול `setup`, `minio-init` ו־`airflow-init` אמורים להסתיים בהצלחה עם `Exited (0)`. אחרי שינוי בקוד שנארז בתמונות Docker, הריצו `docker compose up -d --build`.

| שירות | תפקיד |
| --- | --- |
| `kafka`, `kafka-ui`, `elasticsearch`, `kibana` | תשתית |
| `setup` | חד־פעמי: יוצר את האינדקסים, את תצוגות הנתונים ואת שתי המפות ב־Kibana ומסתיים |
| `bus-producer` | מושך מ־OpenBus כל 60 שניות (`BUS_INTERVAL_SEC`, `BUS_LIMIT`) |
| `cyber-producer` | מושך מ־ThreatFox כל 15 דקות (`CYBER_INTERVAL_SEC`) כשפרופיל `cyber` פעיל |
| `es-sink` | Kafka → Elasticsearch, עבור המפות החיות |
| `landing-sink` | Kafka → `data/landing/` כקובצי NDJSON גולמיים, הקלט של שכבת ה־Batch/Bronze |

לאחר שהשירות `setup` מסיים בהצלחה, המפות זמינות ב־[Kibana → Maps](http://localhost:5601/app/maps): `Israel Live Buses Map` ו־`POC - Global Cyber Radar`. בדיקת מצב: `docker compose ps`, לוגים: `docker compose logs -f bus-producer es-sink`.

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

   העתיקו את [`.env.example`](.env.example) לקובץ `.env` בשורש הפרויקט. אם כבר קיים קובץ `.env`, ערכו אותו בלי לדרוס את שאר ההגדרות. הזינו את המפתח שקיבלתם רק בקובץ `.env`.

   ```dotenv
   ABUSECH_AUTH_KEY=your_free_abusech_auth_key_here
   ```

   אם אתם מריצים רק את מסלול התחבורה, דלגו על שלב זה.

3. **הפעלת תשתיות Docker (Kafka, Kafka UI, Elasticsearch, Kibana)**

   ```shell
   docker compose up -d kafka kafka-ui elasticsearch kibana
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

בחרנו במסלול **התחבורה הציבורית** כי OpenBus מספק גם את לוח הזמנים המתוכנן (GTFS) וגם את נתוני הביצוע (SIRI) ללא צורך במפתח API. כך אפשר להשוות בין התכנון לביצוע לפי קו, מפעיל ותחנה. מסלול הסייבר נשאר זמין בשכבת ה־Streaming (`--profile cyber`).

---

<a id="architecture"></a>

## 3. הארכיטקטורה המלאה (ממומשת)

כל רכיבי ארכיטקטורת היעד ממומשים ורצים מקומית ב־Docker Compose (ארכיטקטורת Lambda: נתיב Streaming בזמן אמת ונתיב Batch יומי). הפרויקט מתמקד במסלול התחבורה הציבורית ומבצע ניתוח **תכנון מול ביצוע** בשתי רמות פירוט:
- **רמת נסיעה וקו:** השוואת נסיעות מתוכננות (`GTFS`) מול נסיעות שבוצעו בפועל (`SIRI`), כולל חישוב אחוז נסיעות חסרות וחריגת משך נסיעה.
- **רמת תחנה:** חישוב איחור הגעה בפועל לכל תחנה (`gtfs_ride_stops` מול `siri_ride_stops`), אחוזון `P90` ושיעור עמידה בזמנים (עד 5 דק' איחור).

```mermaid
flowchart LR
    subgraph sources["OpenBus Stride API"]
        SIRI[SIRI vehicle locations]
        PLAN[GTFS rides + stops + routes]
        ACT[SIRI rides + stops]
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

    subgraph batch["Batch path - Airflow DAG, daily at 07:00 IST"]
        Land --> Mongo[(MongoDB raw zone)]
        PLAN --> Mongo
        ACT --> Mongo
        Mongo --> SparkB[PySpark batch ETL]
        SparkB --> MinIO[(MinIO lake<br/>Parquet silver/gold)]
        SparkB --> PG[(PostgreSQL<br/>star schema + views)]
        PG --> DQ[8 data quality checks]
    end

    subgraph bi["Analytics & BI"]
        PG -->|analyst_ro| Dash[Streamlit Dashboard<br/>5 tabs + PyDeck maps]
        ES --> Dash
    end

    SIRI --> Prod
```

### מודל הנתונים ב־PostgreSQL

כל שורה ב־`dwh.fact_ride` מייצגת נסיעה מתוכננת. המפתח `gtfs_ride_id` מקשר אותה לתחנות שלה ב־`dwh.fact_ride_stop`. בטעינה חוזרת מוחקים את רשומות התחנות לפני הנסיעות, באותה טרנזקציה. הסיכומים היומיים ב־`agg_line_daily` וב־`agg_stop_daily` מזינים את התצוגות `v_operator_daily` ו־`v_stop_delays`. [הגדרות הטבלאות, האילוצים והתצוגות](docker/postgres/sql/dwh_schema.sql)

```mermaid
erDiagram
    dim_date {
        integer date_key PK
        date full_date UK
        smallint day_of_week
        text day_name
        boolean is_weekend
        smallint month
        smallint year
    }
    dim_operator {
        integer operator_key PK
        text operator_name
        timestamptz updated_at
    }
    dim_line {
        integer line_key PK
        integer operator_key FK
        text line_number
        text route_name
        text route_mkt
        text route_direction
        timestamptz updated_at
    }
    fact_ride {
        bigint gtfs_ride_id PK
        integer date_key FK
        integer line_key FK
        integer operator_key FK
        timestamptz planned_start
        timestamptz planned_end
        numeric planned_duration_min
        smallint planned_start_hour
        boolean is_executed
        bigint siri_ride_id
        text vehicle_ref
        numeric actual_duration_min
        numeric duration_delta_min
        boolean duration_outlier
        timestamptz loaded_at
    }
    agg_line_daily {
        integer date_key PK, FK
        integer line_key PK, FK
        integer operator_key FK
        integer planned_rides
        integer executed_rides
        integer missed_rides
        numeric missed_pct
        numeric avg_duration_delta_min
        integer gps_pings
        numeric avg_speed_kmh
        numeric stopped_pct
        timestamptz loaded_at
    }
    dim_stop {
        integer stop_key PK
        text stop_name
        text city
        numeric lat
        numeric lon
        timestamptz updated_at
    }
    fact_ride_stop {
        bigint gtfs_ride_stop_id PK
        bigint gtfs_ride_id FK
        integer date_key FK
        integer line_key FK
        integer operator_key FK
        integer stop_key FK
        smallint stop_sequence
        timestamptz planned_arrival
        smallint planned_arrival_hour
        timestamptz actual_arrival
        numeric gps_distance_m
        numeric arrival_delay_min
        boolean is_observed
        boolean delay_outlier
        timestamptz loaded_at
    }
    agg_stop_daily {
        integer date_key PK, FK
        integer line_key PK, FK
        integer operator_key FK
        integer stop_key PK, FK
        integer planned_stops
        integer observed_stops
        integer valid_delay_stops
        numeric avg_delay_min
        numeric p90_delay_min
        numeric on_time_pct
        numeric late_5m_pct
        timestamptz loaded_at
    }
    dim_operator ||--o{ dim_line : "operator_key"
    dim_date ||--o{ fact_ride : "date_key"
    dim_line ||--o{ fact_ride : "line_key"
    dim_operator ||--o{ fact_ride : "operator_key"
    dim_date ||--o{ agg_line_daily : "date_key"
    dim_line ||--o{ agg_line_daily : "line_key"
    dim_operator ||--o{ agg_line_daily : "operator_key"
    fact_ride ||--o{ fact_ride_stop : "gtfs_ride_id"
    dim_date ||--o{ fact_ride_stop : "date_key"
    dim_line ||--o{ fact_ride_stop : "line_key"
    dim_operator ||--o{ fact_ride_stop : "operator_key"
    dim_stop ||--o{ fact_ride_stop : "stop_key"
    dim_date ||--o{ agg_stop_daily : "date_key"
    dim_line ||--o{ agg_stop_daily : "line_key"
    dim_operator ||--o{ agg_stop_daily : "operator_key"
    dim_stop ||--o{ agg_stop_daily : "stop_key"
```

### רכיבי המערכת

| שכבה | רכיב | קוד |
| --- | --- | --- |
| Ingestion | Producer ל־Kafka, שולף כל דקה מ־OpenBus | [`poc_transit/bus_producer.py`](poc_transit/bus_producer.py) |
| Streaming | צרכן ל־Elasticsearch (at-least-once + DLQ) ו־Spark Structured Streaming לחלונות של 5 דקות | [`es_consumer.py`](es_consumer.py), [`spark_jobs/streaming_line_speed.py`](spark_jobs/streaming_line_speed.py) |
| Landing | צרכן שכותב NDJSON גולמי ומחולק לפי תאריך ושעה כקלט ל־Batch | [`landing_consumer.py`](landing_consumer.py) |
| Raw zone | MongoDB: נקודות GPS, נסיעות ולוחות זמנים לתחנות (`GTFS`/`SIRI`) ומטא־דאטה של קווים | [`batch/openbus.py`](batch/openbus.py), [`batch/raw_zone.py`](batch/raw_zone.py) |
| Silver & Gold | PySpark Batch ETL → MinIO Parquet + מיזוג אטומי ל־Star Schema ב־PostgreSQL (`dim_stop`, `fact_ride`, `fact_ride_stop`, `agg_line_daily`, `agg_stop_daily`, `v_stop_delays`) | [`spark_jobs/transforms.py`](spark_jobs/transforms.py), [`spark_jobs/batch_etl.py`](spark_jobs/batch_etl.py) |
| Orchestration & DQ | Airflow DAG יומי (`07:00` שעון ישראל): `load_pings → extract_plan_actual → spark_batch_etl → data_quality` (8 בדיקות איכות) | [`dags/transit_daily_batch.py`](dags/transit_daily_batch.py), [`batch/quality.py`](batch/quality.py) |
| BI Dashboard | דשבורד Streamlit בעברית (RTL) עם 5 טאבים: מפעילים וקווים, איחורי תחנות במפת PyDeck, מגמות רב־יומיות (ימי חול מול סופ״ש), פילוח שעתי ומפה חיה | [`dashboard/app.py`](dashboard/app.py), [`dashboard/data.py`](dashboard/data.py) |
| Logs | לוגים מובנים משירותי ה־Python שהוגדרו עם `LOG_TO_ES` נשלחים ל־Elasticsearch (`pipeline-logs`) | [`common/es_logging.py`](common/es_logging.py) |

### מה רואים בדשבורד?

- **טאבים 1 עד 4** מציגים מפעילים, תחנות, מגמות ופילוח שעתי מ־PostgreSQL. הריצה ב־07:00 מעבדת את יום השירות הקודם. בהקמה חדשה אין היסטוריה עד לטעינה הראשונה. ימים חסרים דורשים הרצה ידנית כי `catchup=False`.
- **טאב 5** מציג מיקומים מ־`poc-transit-buses` ומדדי מהירות לפי קו מ־`poc-transit-line-speed`. המפיק דוגם מדי דקה. חותמות הזמן של OpenBus עשויות להיות מוקדמות יותר. Spark מחשב חלונות של חמש דקות.
- **רענון** מתבצע בהרצה חוזרת של הדשבורד. לחיצה על **רענן נתונים** מנקה את המטמון, שתוקפו 60 שניות לנתונים היסטוריים ו־15 שניות לנתונים חיים.
- **לוגים** זמינים ב־[Kibana Discover](http://localhost:5601/app/discover). בחרו בתצוגה `Pipeline logs` ובטווח 15 הדקות האחרונות. לדוגמה, חפשו `service : "es-sink"` והציגו את השדות `@timestamp`, `level`, `service` ו־`message`.

### הרצת שכבת ה־Batch, ה־Spark והדשבורד

השירותים האלה כלולים בהרצה עם `.env` לפי הדוגמה. אפשר להפעיל אותם גם ללא קובץ `.env` באמצעות הפקודה הבאה.

```shell
docker compose --profile batch --profile spark up -d --build
```

| ממשק | כתובת | משתמש / הערות |
| --- | --- | --- |
| **Streamlit Dashboard** | http://localhost:8501 | מתחבר ל־PostgreSQL כ־`analyst_ro` (קריאה בלבד) ול־Elasticsearch |
| Airflow | http://localhost:8088 | `admin` / `admin` |
| Spark Master UI | http://localhost:8082 | ניטור ריצות Batch ו־Streaming |
| MinIO Console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| Kibana | http://localhost:5601 | מפות חיות ולוגים (`pipeline-logs`) |
| PostgreSQL | `localhost:5434`, DB `transit_dwh` | `analyst_ro` (קריאה בלבד) / `etl_writer` |
| MongoDB | `localhost:27018`, DB `transit_raw` | `analyst` (קריאה בלבד) / `etl` |

ה־DAG רץ אוטומטית כל יום ב־**07:00 שעון ישראל** עבור יום השירות שהסתיים (לאחר סיום גלישת הלילה ותהליך השידוך הלילי ב־OpenBus). להרצה ידנית או Backfill של תאריך מסוים, לחצו **Trigger DAG w/ config** והזינו `{"service_date": "2026-12-15"}`. כל המשימות אידמפוטנטיות, כך שניתן להריץ מחדש כל יום בבטחה.

- **קבוצת קווים קבועה ל־Backfill:** כברירת מחדל כל יום מנותחים הקווים העמוסים של אותו יום, כך שבשבת נבדקים קווים אחרים לגמרי. כדי שההשוואה בין ימים תהיה הוגנת, הריצו `uv run python -m batch.cli top-lines --date 2026-12-19`, העתיקו את השורה `BATCH_LINE_REFS=...` ל־`.env` והריצו את ה־Backfill מחדש.
- **נתוני תחנות חלקיים:** OpenBus משלים את נקודת ה־GPS הקרובה רק לחלק קטן מהתחנות (כ־7%–10% ביום רגיל), וליום האחרון גם זה עדיין בעיבוד. הדשבורד מציג "כיסוי תחנות" לכל יום, ויום שהכיסוי שלו נמוך מחצי מהכיסוי החציוני (`STOP_COVERAGE_MIN_RATIO`) לא נכלל בממוצעי האיחור. הריצו יום כזה מחדש אחרי יומיים.
- **התקנה קיימת:** הטבלאות `dim_stop`, `fact_ride_stop`, `agg_stop_daily` והאינדקסים החדשים ב־MongoDB נוצרים רק באתחול של volume ריק. בסביבה קיימת הריצו ידנית את קטע `stop-level delays` מתוך [`dwh_schema.sql`](docker/postgres/sql/dwh_schema.sql), או `docker compose down -v` (מוחק את כל הנתונים) ו־Backfill מחדש.

### דוגמאות שאילתות על ה־DWH (`analyst_ro`)

```sql
-- דירוג מפעילים יומי (נסיעות חסרות וחריגת משך)
SELECT operator_name, planned_rides, missed_rides, missed_pct, avg_duration_delta_min
FROM dwh.v_operator_daily
WHERE full_date = '2026-12-15'
ORDER BY missed_pct DESC;

-- התחנות בעלות איחור ההגעה הממוצע הגבוה ביותר
SELECT operator_name, line_number, stop_name, city, avg_delay_min, p90_delay_min, on_time_pct
FROM dwh.v_stop_delays
WHERE full_date = '2026-12-15'
ORDER BY avg_delay_min DESC
LIMIT 10;
```

### אתגרי נתוני אמת שטופלו בפרויקט (OpenBus Stride)

- **זנב לילה ותזמון ריצה:** יום שירות בתחבורה הציבורית בישראל גולש עד ~04:00 בבוקר, ותהליך השידוך הלילי של OpenBus מסתיים לפנות בוקר — לכן ה־DAG תוזמן ל־`07:00` שעון ישראל ונסיעות לילה משויכות נכון ליום השירות.
- **Fallback לשידוך `route_gtfs_ride_id`:** במהלך Backfill שבועי (`2026-12-13`–`2026-12-19`) התגלה שביום ראשון `2026-12-13` השדה `journey_gtfs_ride_id` במקור הוסט ביום קדימה (מה שגרם ל־`96.37%` נסיעות חסרות שגויות). נוספה ב־PySpark וב־Extractor לוגיקת Fallback ל־`route_gtfs_ride_id` כאשר המזהה הראשי אינו קיים בלוח הזמנים של היום — שהחזירה את היום ל־`4.51%` נסיעות חסרות, בעקביות מלאה עם שאר ימי החול.
- **נסיעות SIRI כפולות:** כשכמה נסיעות SIRI מצביעות על אותה נסיעה מתוכננת, נבחרת זו ששעת היציאה המתוכננת שלה הקרובה ביותר לתכנון (ולא הארוכה ביותר, שהייתה מנפחת את חריגת המשך).
- **סינון חריגים (Outliers):** חריגות משך קיצוניות ואיחורי תחנה מחוץ לטווח `[-30, 120]` דק' או מעל מרחק GPS של `200m` מהתחנה מסומנים ומסוננים מהממוצעים ונבדקים אוטומטית ב־8 בדיקות האיכות.

תוצאות שבוע מלא (`2026-12-13`–`2026-12-20`) עם צילומי מסך מהדשבורד: [docs/results.md](docs/results.md).

ההחלטות התכנוניות מתועדות ב־[NOTES.md](NOTES.md), הביצועים ב־[docs/performance.md](docs/performance.md), והאבטחה ב־[docs/security.md](docs/security.md).

---

## 4. מפת דרכים (סטטוס הפרויקט)

### שלב 1: חקר נתונים ואב־טיפוס (POC)
- [x] הקמת מבנה פרויקט, סביבה וירטואלית (`.venv`) ואבטחת מפתחות (`.env`, `.gitignore`).
- [x] חיבור ל־APIs, ניקוי והעשרה (`enrich_bus.py`, `enrich_cyber.py`).
- [x] הקמת `docker-compose.yml` ראשוני (Kafka, Kafka UI, Elasticsearch, Kibana).
- [x] טעינת נתונים מקצה לקצה באמצעות Bulk API ובניית מפות כקוד ב־Kibana.

### שלב 2: הרחבת התשתיות ב־Docker Compose
- [x] שירותי **MongoDB**, **PostgreSQL**, **MinIO**, **Apache Spark** (Master + Worker), **Apache Airflow** ו־**Streamlit Dashboard**, עם פרופילים, healthchecks ומשתני סביבה ב־`.env`.
- [x] Bucket ב־MinIO לשכבות `silver`/`gold` ואזור גולמי (`raw`) ב־MongoDB.

### שלב 3: Streaming ב־Spark
- [x] **Spark Structured Streaming** שקורא ישירות מ־Kafka.
- [x] אגרגציות בחלונות זמן של 5 דקות לכל קו (מספר נקודות, מהירות ממוצעת ושיעור עצירות) הנכתבות ל־**Elasticsearch** (`poc-transit-line-speed`).

### שלב 4: ערוץ ה־Batch והמחסן (Star Schema)
- [x] קליטת JSON גולמי ל־**MongoDB**: נקודות GPS מה־landing zone, ונסיעות, תחנות וקווים מ־OpenBus (`GTFS`/`SIRI`).
- [x] **PySpark Batch ETL**: ניקוי, הסרת כפילויות, Join של תכנון מול ביצוע (כולל Fallback ל־`route_gtfs_ride_id`), חישוב איחורי הגעה ברמת התחנה וזיהוי חריגים.
- [x] **אגם נתונים** ב־MinIO (Parquet מחולק לפי `service_date` / `operator_ref`) ו־**Star Schema** ב־PostgreSQL (`dim_date`, `dim_operator`, `dim_line`, `dim_stop`, `fact_ride`, `fact_ride_stop`, `agg_line_daily`, `agg_stop_daily`, ו־Views אנליטיים).

### שלב 5: תזמור, איכות נתונים ו־Backfill היסטורי
- [x] **Airflow DAG** יומי עם `pool`, ניסיונות חוזרים ופרמטר `service_date` אידמפוטנטי.
- [x] **8 בדיקות איכות נתונים** אוטומטיות (נסיעות ותחנות) שמכשילות את הריצה בכל הפרה.
- [x] **8 ימי שירות רצופים** (`2026-12-13`–`2026-12-20`) ובהם **28,337 נסיעות מתוכננות** על קבוצה קבועה של 60 קווים (כולל קו 143), שנטענו ב־Backfill דרך ה־DAG.

במדגם נכללו הקווים העמוסים שנבחרו בכל יום. הרכב הקווים וכיסוי דיווחי התחנות משתנים בין ימים. היעדר התאמה לדיווח ביצוע אינו מוכיח שהנסיעה בוטלה.

### שלב 6: ויזואליזציה, בונוסים והגשה
- [x] **דשבורד Streamlit אינטראקטיבי** (5 טאבים בעברית, מפות PyDeck לפי חומרת איחור, והשוואת ימי חול מול סוף שבוע).
- [x] **ניטור ולוגים מרכזיים** ב־Kibana (`pipeline-logs`), מפות כקוד ואינדקס אגרגציות Spark.
- [x] **Performance Tuning:** אינדקסים (כולל partial index) וניתוחי `EXPLAIN ANALYZE` ב־[docs/performance.md](docs/performance.md).
- [x] **Security:** הפרדת Roles והרשאות (`analyst_ro` / `etl_writer` ב־PostgreSQL ו־`analyst` / `etl` ב־MongoDB) ב־[docs/security.md](docs/security.md).
- [x] חבילת בדיקות מלאה (`pytest` + טסטי PySpark ב־Docker + `ruff` ב־GitHub Actions CI).
- [x] הכנת מצגת וצילומי גיבוי להדגמה.
- [ ] הצגה והדגמה חיה בכיתה.

---

### הדגמה מודרכת של חמש דקות

לסקירה בלי Docker אפשר לפתוח את [המצגת הסופית ב־PDF](docs/presentation/Final/Israel_Transit_Naya_Final.pdf), להוריד את [קובץ PowerPoint עם הערות הדובר](docs/presentation/Final/Israel_Transit_Naya_Final.pptx) ולעיין ב[תרשימי הארכיטקטורה וה־ERD](docs/presentation/Final/Architecture-and-ERD.pdf). אחרי הורדת הפרויקט פתחו בדפדפן את [דף ההגשה](docs/presentation/Final/Start.html) או את [גיבוי ההדגמה](docs/presentation/Final/Offline-demo.html).

המצגת, צילומי הגיבוי ו[דוח התוצאות](docs/results.md) מבוססים על אותה הרצה: 28,337 נסיעות על קבוצה קבועה של 60 קווים. כדי לקבל את אותם נתונים, העתיקו ל־`.env` את השורה `BATCH_LINE_REFS=...` מהדוח והריצו את ה־DAG לכל יום מ־13 עד 20 בדצמבר.

במחשב Windows עם Docker Desktop ו־Python 3.10 ומעלה, הריצו משורש הפרויקט אחרי הקמת הסביבה וטעינת נתוני 15 בדצמבר 2026 עבור קו 143.

```powershell
.\docs\presentation\Live-Demo.cmd
```

[מדריך ההדגמה](docs/presentation/Live-Demo.md) מפרט את השלבים ואת בדיקות המוכנות. ההפעלה בודקת את הנתונים הקיימים ומציגה את תוצאות הבדיקות בדפדפן. היא אינה טוענת נתונים היסטוריים. אפשר להיעזר גם ב[שאלות ותשובות על הארכיטקטורה](docs/q_a.md).

### איך עובדים על הקוד (Git workflow)

- `main` תמיד במצב שעובד. כל שינוי נעשה ב־branch נפרד ונכנס דרך **Pull Request**.
- על כל Pull Request רץ CI ([`ci.yml`](.github/workflows/ci.yml)) עם lint, עיצוב, בדיקות יחידה, בדיקות Spark ואימות של `docker-compose.yml`. ממזגים רק כשהכול ירוק.
- לפני commit מריצים `uv run pytest` ו־`uv run ruff check .`. אחרי `uv run pre-commit install`, בדיקות Ruff רצות אוטומטית על קובצי Python שנכללים ב־commit. את `pytest` עדיין מריצים בנפרד.
- הקוד, ההערות וה־commits כתובים באנגלית. ה־README בעברית.
- הסודות נמצאים רק ב־`.env`, שלא נכנס ל־git. ב־`.env.example` יש רק ערכי דוגמה.
