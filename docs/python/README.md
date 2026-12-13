# Eigene Python-Skripte für SmartDataJobs

Diese Anleitung beschreibt den Vertrag für ein registriertes Skript, das als `PythonAction` in einem JobRunner-Pipeline-Lauf ausgeführt wird. Ein vollständiges Grundgerüst liegt in [smartdata_reader.py](smartdata_reader.py).

## Ablauf

1. SmartDataJobs startet das registrierte Skript auf dem konfigurierten Python-Host. Das Skript erhält seine Konfiguration über Umgebungsvariablen; stdin wird geschlossen.
2. Das Skript liest Eingabedaten über die SmartData-Records-API. Bei einem direkten Vorgänger mit `outputRef` kann es genau diese Records laden; andernfalls kann es die konfigurierte Eingabe-Collection und Abfrage verwenden.
3. Das Skript verarbeitet die Records und schreibt das Ergebnis selbst in die konfigurierte SmartData-Ausgabe-Collection.
4. Das Skript schreibt **nur** eine kleine JSON-Referenz auf stdout. SmartDataJobs prüft sie und speichert sie als `outputRef` im Action-Ergebnis. Der normale JobRunner protokolliert dieses Ergebnis und reicht es an den nächsten Edge-Nachfolger weiter.

Die Datensätze selbst werden nie über stdin oder stdout übertragen.

## Jobparameter

- `scriptPath`: relativer `.py`-Pfad unterhalb des konfigurierten Skriptverzeichnisses; alternativ `scriptId` plus positive `scriptVersion`.
- `smartdataurl`: Basis-URL der SmartData-Installation, zum Beispiel `https://host/SmartData`.
- `storage`, `collection`: Eingabe-Storage und -Collection für eine SmartData-Abfrage.
- `outputStorage`, `outputCollection`: Ziel für die vom Skript erzeugten Records. Beide müssen angegeben werden.
- `filter`: optionale Filter, durch Semikolon getrennt, z.B. `site_id,eq,42;active,eq,true`.
- `includes`: optionale kommaseparierte Attributliste.
- `dateattr`, `start`, `end`: optionale Zeitbereichsgrenzen.
- `order`, `size`: Sortierung und maximale Anzahl gelesener Records.
- `parameters`: optionales JSON-Objekt mit fachlichen Parametern des Skripts.
- `timeoutSeconds`: Zeitlimit von 1 bis 3600 Sekunden, Standard 300.

Eine Beispielkonfiguration:

```json
{
  "scriptPath": "normalize_measurements.py",
  "smartdataurl": "https://smartdata.example/SmartData",
  "storage": "smartmonitoring",
  "collection": "measurements_raw",
  "outputStorage": "smartmonitoring",
  "outputCollection": "measurements_normalized",
  "filter": "device_id,eq,17",
  "size": 500,
  "parameters": {"minimum": 0}
}
```

## Umgebungsvariablen

| Variable | Inhalt |
| --- | --- |
| `SMARTDATA_URL` | SmartData-Basis-URL ohne abschließenden Slash |
| `SMARTDATA_STORAGE`, `SMARTDATA_COLLECTION` | konfigurierte Eingabe-Collection |
| `SMARTDATA_FILTER`, `SMARTDATA_INCLUDES` | optionale Abfrageparameter |
| `SMARTDATA_DATEATTR`, `SMARTDATA_START`, `SMARTDATA_END` | optionale Zeitfilter |
| `SMARTDATA_ORDER`, `SMARTDATA_SIZE` | optionale Sortierung und Abfragelimit |
| `SMARTDATA_OUTPUT_STORAGE`, `SMARTDATA_OUTPUT_COLLECTION` | konfigurierte Ziel-Collection |
| `SMARTDATA_PARAMETERS` | JSON-Objekt aus dem Jobparameter `parameters` |
| `SMARTDATA_INPUT_REF` | JSON-Referenz aus dem direkten Vorgänger, falls dieser `outputRef` geliefert hat |
| `SMARTDATA_APPTOKEN` | serverseitig konfigurierte SmartData-App-Berechtigung zum Schreiben |

Der App-Token wird nicht in Jobparametern gespeichert. Er wird vom JobRunner zur Laufzeit bereitgestellt. Das Skript darf ihn weder ausgeben noch in Fehlermeldungen oder Datensätzen speichern. Der Token wird für den POST-Aufruf als `apptoken`-Queryparameter verwendet.

## Eingabe lesen

Wenn `SMARTDATA_INPUT_REF` gesetzt ist, enthält es ein Objekt der Form:

```json
{"storage":"smartmonitoring","collection":"measurements_normalized","ids":[101,102]}
```

Das Skript kann jeden Datensatz über `GET /smartdata/records/{collection}/{id}?storage=...` laden. Das Beispielskript macht das automatisch. Ohne diese Referenz liest es die konfigurierte Eingabe-Collection mit den angegebenen Filtern. Der öffentliche Lesezugriff muss für den Python-Host erreichbar und erlaubt sein.

Wenn eine `ReadDataAction` zwischen Python-Schritten die Referenz auflösen soll, muss bei dieser Action `useoutputref=true` gesetzt werden. Dann lädt sie die Records und liefert sie als `records`; `WriteDataAction` kann dieses Feld beispielsweise mit `prejobfield=records` übernehmen.

## Ergebnis schreiben und zurückgeben

Das Skript schreibt ein JSON-Objekt oder JSON-Array per POST an:

```text
POST {SMARTDATA_URL}/smartdata/records/{SMARTDATA_OUTPUT_COLLECTION}/?storage={SMARTDATA_OUTPUT_STORAGE}&apptoken={SMARTDATA_APPTOKEN}
Content-Type: application/json
```

SmartData antwortet mit den IDs der angelegten Records. Nach erfolgreichem Schreiben gibt das Skript genau eine JSON-Zeile auf stdout aus:

```json
{"storage":"smartmonitoring","collection":"measurements_normalized","ids":[101,102]}
```

Die `storage`- und `collection`-Werte müssen exakt `outputStorage` und `outputCollection` entsprechen. `ids` muss mindestens eine positive Ganzzahl enthalten. Diese Referenz wird von der Action unter `outputRef` weitergereicht. Große Ergebnisdaten gehören in SmartData, nicht in diese Ausgabe.

**stdout ist ausschließlich für diese Referenz reserviert.** Debug-Ausgaben und Fortschritt gehören nach stderr. Bei einem Fehler soll das Skript eine verständliche, geheimnisfreie Meldung nach stderr schreiben und mit einem Exit-Code ungleich null enden. Ein fehlender oder ungültiger stdout-Vertrag wird ebenfalls als fehlgeschlagene Action protokolliert.

## Skriptregistrierung und Laufzeit

Das Skript muss bereits unterhalb des konfigurierten `python.ssh.remoteWorkdir` auf dem Python-Host liegen. `scriptPath` ist relativ zu diesem Verzeichnis; absolute Pfade und `..`-Segmente werden abgelehnt. Alternativ wird aus `scriptId` und `scriptVersion` der Dateiname `<scriptId>_v<version>.py` gebildet.

SmartDataJobs benötigt auf dem Server eine `SmartDataJobs_config.properties` mit Python-Hosteinstellungen und dem Service-Token:

```properties
python.ssh.user=...
python.ssh.password=...
python.ssh.host=...
python.ssh.port=22
python.ssh.python=python3
python.ssh.remoteWorkdir=/opt/smartdata/scripts
smartdata.apptoken=...
```

Verwende ein virtuelles Environment auf dem Python-Host, wenn zusätzliche Pakete erforderlich sind, und trage dessen Interpreterpfad bei `python.ssh.python` ein. Das Skript sollte keine Abhängigkeiten installieren oder Dateien außerhalb seines vorgesehenen Arbeitsverzeichnisses verändern.
