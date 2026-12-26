# Fantasy Data Pump

Keeps a weekly history of what ESPN projected for NFL fantasy players and what they then did.

## Language

**Player**:
An ESPN fantasy-eligible entry identified by ESPN's player id, including team defences.
_Avoid_: Athlete

**Season**:
The NFL year, labelled by the calendar year it starts in.

**Week**:
An ESPN scoring period within the regular **Season**.
_Avoid_: Round, scoring period

**Projection**:
ESPN's expected stats and fantasy points for a **Player** in a **Week**.
_Avoid_: Forecast, prediction

**Actual**:
What the **Player** really recorded in that **Week**.
_Avoid_: Result

**Fantasy points**:
The single score ESPN scoring gives a **Player** for a **Week**, stored here as full **PPR**.
_Avoid_: Score

**PPR**:
Scoring that awards a point per reception.

**Stat breakdown**:
The per-category stats behind a **Projection** or an **Actual**.

**Draft rank**:
ESPN's preseason ordering of **Players**, separate for PPR and standard scoring.

**ADP**:
Average draft position of a **Player** across ESPN drafts.

**Percent owned / Percent started**:
The share of ESPN fantasy teams that roster, or start, a **Player**.

**Watson projection**:
An archived ESPN Watson outlook for a **Player** and **Week**, with a low score, high score, score distribution and boom and bust likelihoods.

**Boom / Bust**:
A **Player** finishing far above, or far below, what was expected.
