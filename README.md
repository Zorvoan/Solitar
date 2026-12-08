#
 Soliter


Klávesnicový sběrač pro Datapoint ingest API. Posílá dávky po ~1 s, lokální
kopie do 
`soliter.txt`
.
##
 Spuštění ze zdrojáku

    pip install -r requirements.txt
    python soliter.py
##
 Spuštění z exe

1.
 Stáhni 
`Soliter.zip`
 z posledního Release.
2.
 Rozbal vedle 
`.env`
 (
`.env`
 už v klonu je).
3.
 Spusť 
`Soliter\Soliter.exe`
.
##
 Konfigurace

`.env`
 vedle exe: 
`INGEST_API_URL`
, 
`INGEST_API_TOKEN`
, 
`INGEST_SOURCE`
.
Bez 
`.env`
 se nic neodešle, chyba jde do 
`soliter-error.log`
.
##
 Build

    pyinstaller --onedir --noconsole --clean --name Soliter soliter.py
