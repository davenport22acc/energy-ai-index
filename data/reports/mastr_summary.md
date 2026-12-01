# MaStR DE, Stand 2026-12-01

Einheiten Wind, PV und Speicher ab 1 MW. Quelle: Marktstammdatenregister, Datenlizenz Deutschland 2.0.

## Nach Technologie und Status

| technology   | status                    |   units |    mw |
|:-------------|:--------------------------|--------:|------:|
| solar        | In Betrieb                |    8481 | 39829 |
| solar        | In Planung                |     793 |  7466 |
| solar        | Endgültig stillgelegt     |      19 |    80 |
| solar        | Vorübergehend stillgelegt |       7 |    11 |
| storage      | In Betrieb                |     691 | 14691 |
| storage      | In Planung                |     749 | 12964 |
| storage      | Endgültig stillgelegt     |      11 |   134 |
| storage      | Vorübergehend stillgelegt |      10 |    17 |
| wind         | In Betrieb                |   26689 | 81369 |
| wind         | In Planung                |    8668 | 55044 |
| wind         | Endgültig stillgelegt     |    1920 |  3123 |
| wind         | Vorübergehend stillgelegt |      18 |    29 |

## Pipeline (nicht in Betrieb) nach Bundesland, MW

| state                           |   solar |   storage |   wind |
|:--------------------------------|--------:|----------:|-------:|
| Nordrhein-Westfalen             |     410 |      1452 |  13689 |
| Niedersachsen                   |     628 |       575 |  12498 |
| Brandenburg                     |    1201 |      2616 |   6107 |
| Bayern                          |    2011 |      1874 |   2781 |
| Mecklenburg-Vorpommern          |     994 |       711 |   3657 |
| Schleswig-Holstein              |     358 |       485 |   3781 |
| Sachsen                         |     164 |      2969 |   1134 |
| Sachsen-Anhalt                  |     591 |       641 |   3032 |
| Rheinland-Pfalz                 |     295 |       597 |   3362 |
| Hessen                          |     211 |       176 |   2970 |
| Baden-Württemberg               |     364 |       730 |   1921 |
| Thüringen                       |     255 |       175 |   1653 |
| Ausschließliche Wirtschaftszone |       0 |         0 |   1245 |
| Saarland                        |      46 |        35 |    323 |
| Bremen                          |       0 |        65 |     32 |
| Berlin                          |      23 |        10 |      0 |
| Hamburg                         |       8 |         5 |     12 |

## Gefundene Spalten

- wind: unit_id=EinheitMastrNummer, name=NameStromerzeugungseinheit, status=EinheitBetriebsstatus, kw=Nettonennleistung, state=Bundesland, plz=Postleitzahl, municipality=Gemeinde, lat=Breitengrad, lon=Laengengrad, operator_id=AnlagenbetreiberMastrNummer, commissioning=Inbetriebnahmedatum, planned_commissioning=GeplantesInbetriebnahmedatum, registered=Registrierungsdatum, permit_id=GenMastrNummer, eeg_id=EegMastrNummer, location_id=LokationMastrNummer
- solar: unit_id=EinheitMastrNummer, name=NameStromerzeugungseinheit, status=EinheitBetriebsstatus, kw=Nettonennleistung, state=Bundesland, plz=Postleitzahl, municipality=Gemeinde, lat=Breitengrad, lon=Laengengrad, operator_id=AnlagenbetreiberMastrNummer, commissioning=Inbetriebnahmedatum, planned_commissioning=GeplantesInbetriebnahmedatum, registered=Registrierungsdatum, permit_id=GenMastrNummer, eeg_id=EegMastrNummer, location_id=LokationMastrNummer
- storage: unit_id=EinheitMastrNummer, name=NameStromerzeugungseinheit, status=EinheitBetriebsstatus, kw=Nettonennleistung, state=Bundesland, plz=Postleitzahl, municipality=Gemeinde, lat=Breitengrad, lon=Laengengrad, operator_id=AnlagenbetreiberMastrNummer, commissioning=Inbetriebnahmedatum, planned_commissioning=GeplantesInbetriebnahmedatum, registered=Registrierungsdatum, permit_id=GenMastrNummer, eeg_id=EegMastrNummer, location_id=LokationMastrNummer
