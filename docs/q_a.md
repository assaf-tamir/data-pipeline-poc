# שאלות ותשובות טכניות וארכיטקטוניות (Q&A)

מסמך זה מרכז שאלות טכניות וארכיטקטוניות צפויות להצגת פרויקט הגמר (**ניטור תחבורה ציבורית בישראל — GTFS מול SIRI**), יחד עם תשובות ממוקדות המבוססות על המימוש בפועל.

---

### 1. למה גם `es-sink` ב-Python וגם Spark Structured Streaming על אותו Topic ב-Kafka? זו לא כפילות?
זו הפרדת אחריות (Separation of Concerns) באמצעות **Consumer Groups** נפרדים על הנושא `transit.buses`:
* **`es-sink`** מבצע קליטה מהירה של אירוע-אירוע למפה החיה (`poc-transit-buses`) עם כתיבת Bulk (כל 50 הודעות או ~2 שניות) וניתוב הודעות פגומות ל-DLQ (`pipeline.dlq`).
* **Spark Structured Streaming** מבצע אגרגציה בחלונות זמן של 5 דקות לכל קו (כמות פינגים, מהירות ממוצעת ושיעור עצירות) וכותב ל-`poc-transit-line-speed`.
* הצרכן השלישי (**`landing-sink`**) שומר NDJSON גולמי ומחולק (`topic/dt/hour`) כקלט לשכבת ה-Batch.

---

### 2. למה להחזיק גם MongoDB, גם MinIO וגם PostgreSQL — למה לא לשמור הכול במקום אחד?
כל שכבה משרתת תפקיד שונה בארכיטקטורה:
* **MongoDB (`transit_raw`):** משמש כ-Raw Zone גמיש ל-JSON עם `upsert` אידמפוטנטי ושליפות מהירות של הקווים העמוסים ביותר.
* **MinIO:** אגם הנתונים (Data Lake) השומר קובצי Parquet מחולקים לפי `service_date` ו-`operator_ref` לשכבות `silver` ו-`gold`.
* **PostgreSQL (`transit_dwh`):** מחסן הנתונים (DWH) הממודל ב-Star Schema לשאילתות אנליטיות ו-BI מהיר.

*(בייצור בענן ניתן לאחד את ה-Raw והאגם לטבלאות Apache Iceberg / Delta Lake מעל S3).*

---

### 3. איך אתם מבטיחים שאין אובדן נתונים או כפילויות אם שירות נופל באמצע ריצה?
* **בערוץ ה-Streaming:** ה-Producer רץ עם `enable.idempotence` ו-`acks=all`. הצרכן עובד במודל **at-least-once** (שמירת offsets מתבצעת רק אחרי אישור Bulk מ-Elasticsearch) עם מזהה מסמך דטרמיניסטי (`vehicle_id + timestamp`) שהופך קריאה חוזרת לעדכון ולא לכפילות. הודעות פגומות מועברות ל-`pipeline.dlq` בלי לעצור את הזרם.
* **בערוץ ה-Batch:** מחיצות ה-Parquet ב-MinIO נדרסות לפי `service_date`, והמיזוג ל-PostgreSQL מתבצע דרך טבלאות `staging` בתוך **טרנזקציית SQL אחת** (Rollback אוטומטי בכל כשל).

---

### 4. למה הוספתם טבלאות `agg_line_daily` ו-`agg_stop_daily` בנוסף ל-`fact_ride` ו-`fact_ride_stop`?
זו שכבת **Gold מחושבת מראש (Pre-aggregated)** לביצועים מהירים ב-BI:
* טבלאות ה-`fact` שומרות את הפירוט המלא (עשרות אלפי שורות ליום) עבור Drill-down ובדיקות איכות.
* טבלאות ה-`agg` וה-Views (`v_operator_daily`, `v_stop_delays`) מאפשרים לדשבורד ה-Streamlit להגיב בתת-שנייה בלי לסרוק את כל שורות ה-Fact.
* כדי למנוע סטייה ביניהן, שתיים מ-8 בדיקות ה-`data_quality` מאמתות אוטומטית את ההתאמה בין ה-`agg` ל-`fact` בכל ריצה.

---

### 5. איך תיקון ה-Fallback ל-`route_gtfs_ride_id` (באג ה-`2026-12-13`) לא מייצר שידוכים שגויים בשאר הימים?
ה-Fallback מופעל ב-`silver_rides` **רק** כאשר ה-`gtfs_ride_id` הראשי חסר או אינו קיים בכלל ב-GTFS של אותו יום שירות. נסיעת SIRI אחת משודכת לכל היותר לנסיעה אחת, המזהה הראשי תמיד מקבל עדיפות, ויש טסט Spark ייעודי (`test_silver_rides_falls_back_to_route_gtfs_ride_id`) שמאמת את ההתנהגות הזו.

---

### 6. למה ה-DAG מתוזמן ל-07:00 בבוקר ולא מיד אחרי חצות? ומה קורה אם המחשב היה כבוי?
* יום שירות בתחבורה הציבורית בישראל גולש עד ~04:00 (Night Tail), ותהליך השידוך הלילי של OpenBus Stride מסתיים רק לפנות בוקר — ראינו זאת בפועל על `2026-12-20` (בריצת 03:00 התקבלו `100%` נסיעות חסרות, ובריצת 07:00 השיעור ירד ל-`4.30%`).
* הגדרנו `catchup=False` כדי שה-Scheduler לא יציף את ה-API הציבורי לאחר הפסקה; כל יום שפוספס ניתן להשלים בפקודת Trigger אידמפוטנטית עם פרמטר `service_date`.

---

### 7. בבונוס 8 (ELK Logs) הוזכר Logstash ללוגי Docker — למה ויתרתם עליו?
כדי לחסוך משאבים בסביבה מקומית ולהימנע מפרסור Regex שביר, כתבנו Handler ייעודי (`common/es_logging.py`) שמזרים לוגים מובנים (JSON) ישירות מכל שירותי ה-Python לאינדקס `pipeline-logs` ב-Elasticsearch וב-Kibana. במעבר לייצור נוסיף Filebeat או Logstash לאיסוף גם של לוגי התשתית (Kafka, Spark, Postgres, Airflow).

---

### 8. מה היה צוואר הבקבוק הראשון אם מחר הייתם מרחיבים את המערכת לכל הקווים בארץ (פי 100 נתונים)?
שלושה שינויים עיקריים יידרשו:
1. **שליפת נתונים:** במקום קריאות REST לקווים נבחרים מ-API מוגבל קצב (`pool=openbus_api`), מעבר לטעינת קובצי Dump יומיים מרוכזים.
2. **אחסון ו-DWH:** מעבר מ-JDBC staging ל-DWH קולומנרי (Redshift / BigQuery / Snowflake) עם טעינת `COPY` מקבילית מ-S3 בפורמט Iceberg / Delta Lake.
3. **Streaming:** הגדלת מספר ה-Partitions והברוקרים ב-Kafka (MSK) והוספת **Schema Registry** (Avro / Protobuf) לאכיפת חוזי נתונים.

---

> **טיפ להצגה:** אם עולה שאלה על רכיב שלא מומש בגרסה המקומית (כמו Alerting או Schema Registry), התשובה החזקה ביותר היא: *"בחרנו שלא לממש זאת בסביבת ה-Docker המקומית מסיבה X, ובפריסת Production בענן היינו מוסיפים Y."*
