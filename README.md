Spennende
=========

> Har du fått med deg at Infotrygd har gjort endringer på en person?
>
> Nei, spennende!

Forteller Spleis når noe er endret på en person i Infotrygd, slik at Spleis kan oppdatere saken.

## Hva appen gjør

Endringer i Infotrygd replikeres til Kafka. Appen lagrer hver endring og sender en beskjed om at personen er endret. Kommer det flere endringer på samme person tett etter hverandre, venter appen litt og sender én beskjed for dem. Appen sjekker hvert minutt om det er beskjeder som er klare til å sendes.

## Integrasjoner

- **Mottar** endringer fra Infotrygd på topicen `tbd.infotrygd.replikering.v1`, som `infotrygd-replikering` skriver til.
- **Henter** gjeldende fødselsnummer for personen fra Speed.
- **Sender** beskjed om endringen på topicen `tbd.teknisk.v1`. Spleis leser den.

## Overvåking

Det går varsel til Slack hvis appen ikke har fått noen endringer fra Infotrygd på 15 minutter i arbeidstiden. Regelen ligger i [`.nais/spennende-replikering-alert.yaml`](.nais/spennende-replikering-alert.yaml), sammen med råd om hva du gjør hvis replikeringen er nede.

# Hvorfor heter det Spennende?

Spennende er ansvarlig for å håndtere situasjoner der det har skjedd endringer på en person i Infotrygd. Da sendes det et signal over Kafka fra stormaskin-miljøet, og dette bruker vi til å kjøre oppdateringer av våre personer i Spleis.

Alt dette er litt spennende, for det er mye som kan gå galt, og mye som har gått galt.

# Henvendelser
Spørsmål knyttet til koden eller prosjektet kan stilles som issues her på GitHub.

## For NAV-ansatte
Interne henvendelser kan sendes via Slack i kanalen #område-helse.