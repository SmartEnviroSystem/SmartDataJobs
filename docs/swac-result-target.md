# Zielauswahl für WriteData

## Übergabe aus dem PipelineEditor

Auf dem SWAC-Branch `Thema4/feature/filter-after-consolidation` erstellt
`PipelineResultExport.js` neue Tabellen direkt über SmartData. Nach der Anlage ist die
Tabelle bereits ausgewählt. Für beide Varianten übergibt der Editor daher beim Speichern
den ausgewählten Namen und `append` an den abschließenden `WriteData`-Job.
Bei einer konfigurierten Konsolidierung verknüpft SWAC beim Speichern den
`ReadData`-Startjob über optionale weitere Jobs mit `WriteData`.

| Schlüssel in datajobs_params | Typ | Wert oder Herkunft |
|---|---|---|
| smartdataurl | url | /SmartData |
| storage | string | smartmonitoring |
| collection | string | pipeline.target |
| format | string | pipeline.targetConfig.format, nur table |
| write_mode | string | pipeline.targetConfig.writeMode, nur append beim SWAC-Export |
| prejobfield | string | records |

Die Parameter gehören zur ID des Schreibjobs (`datajob_id`). Bestehende Werte beim
Wechsel der Tabelle aktualisieren. Die letzte aktive Kante benötigt `runon=success`
und `propagateinput=true`. Der Zielname kommt aus der Zielmaske. Das Feld
`consolidation.target_table` ist dafür ungeeignet.

Der Editor sollte bei fehlender Auswahl, `replace` oder `upsert` den Start mit einem
Hinweis abbrechen. Das Backend lehnt diese Modi ab. Die lokale Option
`includeTimestamp` hat im SWAC-Tabellenschema keine eigene Spalte.
Den manuellen Export und den Pipeline-Schreibjob für dasselbe Ergebnis nur einmal
auslösen. Jeder erfolgreiche Schreibvorgang hängt neue Zeilen an.

## Benannte Tabelle direkt im Backend anlegen

Falls die Oberfläche die Tabelle noch nicht angelegt hat, kann der Job sie mit
`write_mode=create` anlegen und im selben Schritt befüllen.

```json
{
  "smartdataurl": "/SmartData",
  "storage": "smartmonitoring",
  "collection": "luftwerte",
  "format": "table",
  "write_mode": "create",
  "prejobfield": "records"
}
```

Der Name beginnt mit einem Kleinbuchstaben, enthält nur Kleinbuchstaben, Ziffern
und Unterstriche, hat höchstens 63 Zeichen und beginnt nicht mit `pg_`.
Ein belegter Name führt zum Fehler. Für weitere Läufe auf dieselbe Tabelle
muss der Job auf `append` umgestellt werden. Der Job ändert seine Parameter nie selbst.

## Daten und Rückmeldung

| Zielspalte | Inhalt |
|---|---|
| id | Automatisch vergebener Primärschlüssel |
| batch_key | chainrunid als UUID-Text |
| row_no | Position ab 1 innerhalb der Ausgabe |
| filter_rule | Text aus filter_rule im direkten Vorgängerergebnis, sonst leer |
| source_a_name, source_b_name | Quellnamen aus dem letzten Lyser-Aufruf mit zwei Quellen im Ausführungspfad, sonst leer |
| row_json | Vollständige Ergebniszeile als JSON-Text, einschließlich vorhandener Zeitstempel |

Der Schreibjob übernimmt die übergebenen Zeilen. SmartDataLyser hat die aktiven Filter bereits vor der Übergabe angewendet.
Die Lauf-ID verbindet die Zeilen mit dem Laufprotokoll. Die Grenzen liegen bei
20.000 Zeilen und 5.000.000 Bytes für das JSON-Array im Exportformat.
Bei null Zeilen legt `create` eine leere Tabelle an und `append` prüft das Ziel ohne Insert.

Der Schritt benötigt eine lokale PostgreSQL-Jobtransaktion. Bei `append` müssen
Tabellenname und Spaltenschema passen. Bei Fehlern wird der Schreibschritt zurückgerollt.
Eine registrierte Quelle als Ziel führt zu `error.code=SOURCE_AS_TARGET`.
Die Meldung steht in `statemsg`. Bei Erfolg enthält das Action-Ergebnis
`state=finished`, `storage`, `collection`, `write_mode`, `chainrunid` und `rowCount`.

Für bisherige Jobs ohne `format` und `write_mode` bleibt das Verhalten erhalten.
Ohne `collection` entsteht eine flache Tabelle pro Lauf. Mit `collection` gilt der
bisherige SmartData-Schreibweg. Diese flachen Tabellen haben ein anderes Schema
als die SWAC-Exporttabellen.

## Konsolidierung über ReadData

Der Startjob verwendet `requestmethod=POST`, `url` und einen als JSON-Text gespeicherten
`body`. Die SmartData-URL steht ausschließlich in den Quellen. SWAC und ReadData
verwenden dieselben relativen API-Pfade und denselben Request-Inhalt.

Beispiel für `/SmartDataLyser/smartdatalyser/aggregation/timestampmatching`

```json
{
  "datasources": [
    {"smartdataurl":"/SmartData","storage":"smartmonitoring","collection":"luft","dateattribute":"ts"},
    {"smartdataurl":"/SmartData","storage":"smartmonitoring","collection":"wetter","dateattribute":"zeit"}
  ],
  "matching_mode":"union",
  "tolerance_seconds":30,
  "result_filter":{"mode":"or","rules":[
    {"hours":24,"path":["a_temperature"],"operator":"gt","value":20},
    {"hours":168,"path":["b_humidity"],"operator":"lt","value":60}
  ]}
}
```

Für `/SmartDataLyser/smartdatalyser/aggregation/temporalcluster` ersetzt SWAC die
Matching-Parameter durch `auto_mapping=true`, `cluster_seconds` und
`onlyclosedclusters=false`. Numerische Spalten außer `id` werden je Quelle gemittelt.
Die bisherigen expliziten Zuordnungen über `mapping` bleiben im Lyser unterstützt.
Bei beiden SWAC-Verfahren gilt die Grenze von 10.000 Zeilen je Quelle.

Die Antwort enthält `records`. Für SWAC liefert Lyser dazu `unfilteredCount` und
`rowCount`. Alle Zeiträume enden beim neuesten gültigen Ergebniszeitpunkt
vor der Filterung. Beim Matching zählt die Zeit aus A, bei alleinstehenden
B-Zeilen die aus B. Bei Mittelwerten zählt der mittlere Messzeitpunkt `ts`.
Pro Regel sind 24, 168 oder 720 Stunden einschließlich der Untergrenze möglich.
0 steht für alle Daten. Eine Regel nur mit positivem `hours` filtert allein nach
Zeit. Andernfalls müssen Zeitraum und Vergleich gemeinsam zutreffen.
`mode` verknüpft die Regeln mit `and` oder `or`. Keine Regeln lassen alle Zeilen durch.

### Betrieb und Migration

SmartDataJobs löst die beiden relativen Pfade über `consolidation.lyserurl` auf
(Standard `http://localhost:8080/SmartDataLyser`). Falls erforderlich, kann die
Serverkonfiguration `consolidation.authorization` für den Authorization-Header
dieser Aufrufe enthalten. Keine Zugangsdaten im Entwurf ablegen.
SmartDataLyser verwendet für die beiden SWAC-Verfahren die konfigurierte
`consolidation.smartdataurl` (Standard `http://localhost:8080/SmartData`).
Abweichende absolute SmartData-Adressen müssen mit dieser Einstellung übereinstimmen.
Für gleiche Ergebnisse benötigen Dienst und Vorschau dieselben Leserechte.

Beim konfigurierten `startAll` und vor einem direkten Start erkennt SmartDataJobs
die bisherigen Namen `TimestampMatchingAction`, `TimestampMatching`,
`TemporalConsolidation` und `TemporalConsolidationAction`. Die lokale
PostgreSQL-Transaktion sperrt den Job und ersetzt Action und Parameter gemeinsam.
IDs, Namen und Kanten bleiben erhalten. Bei mehrdeutigen Parametern wird die
Umstellung für den betroffenen Job zurückgerollt. Bereits umgestellte Jobs werden
übersprungen. Die bisherigen Vorschaufilter gelangen erst beim erneuten Speichern
des Entwurfs in den Request. Der manuelle Export bleibt ein separater Schreibvorgang.
