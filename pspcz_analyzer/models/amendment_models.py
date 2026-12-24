"""Data models for amendment voting analysis.

Dataclasses representing parsed amendment votes from stenographic records
and their aggregation per bill.
"""

from dataclasses import dataclass, field


@dataclass
class AmendmentVote:
    """A single amendment vote parsed from a stenographic record.

    Attributes:
        letter: Amendment letter designation (e.g. "A", "B1", "E1 a F2").
        vote_number: Vote number (cislo) from steno text.
        id_hlasovani: Resolved vote ID from hl_hlasovani table.
        submitter_names: Names of amendment submitters from steno text.
        submitter_ids: Resolved id_osoba values for submitters.
        description: Brief text from steno context.
        committee_stance: Committee recommendation.
        proposer_stance: Proposer's position on the amendment.
        result: Vote outcome.
        is_revote: True if this is a re-vote after a challenge.
        original_vote_number: The challenged vote number (if is_revote).
        is_withdrawn: True if the amendment was withdrawn before voting.
        grouped_with: Other amendment letters voted together.
        is_final_vote: True for "zákon jako celku" final passage vote.
        is_leg_tech: True for §95 legislative-technical corrections.
        is_procedure: True for a vote on the voting procedure, not on an amendment.
        is_unvotable: True when the steno says the letter became unvotable.
        match_source: How the vote was tied to the letter: "letter" (the steno names it),
            "vote_title" (psp.cz's vote title names it), "committee_name" (only the
            committee is named; uncertain), "submitter_name" (only the submitting MP is
            named; uncertain), "" (no vote).
        amendment_text: Per-amendment text from PDF (or combined blob for legacy).
        summary: LLM-generated Czech summary.
        summary_en: LLM-generated English summary.
        pdf_submitter_names: Nominative-case submitter names from PDF header.
        pdf_letter_raw_text: Raw text of this letter's full PDF section.
    """

    letter: str
    vote_number: int
    id_hlasovani: int | None = None
    submitter_names: list[str] = field(default_factory=list)
    submitter_ids: list[int] = field(default_factory=list)
    submitter_parties: list[str] = field(default_factory=list)
    description: str = ""
    committee_stance: str | None = None
    proposer_stance: str | None = None
    result: str = ""
    is_revote: bool = False
    original_vote_number: int | None = None
    is_withdrawn: bool = False
    grouped_with: list[str] = field(default_factory=list)
    is_final_vote: bool = False
    is_leg_tech: bool = False
    is_procedure: bool = False
    is_unvotable: bool = False
    match_source: str = ""
    amendment_text: str = ""
    summary: str = ""
    summary_en: str = ""
    summary_warning: bool = False  # automatic check (#97) found a possible error
    summary_reviewed: bool = False  # corrected or confirmed in /admin/corrections
    pdf_submitter_names: list[str] = field(default_factory=list)
    pdf_letter_raw_text: str = ""


# Sitting number of bills whose amendments are not voted yet; their key is (0, ct)
PENDING_SCHUZE = 0


@dataclass
class BillAmendmentData:
    """All amendment data for a single bill (tisk) in one session agenda item.

    Attributes:
        period: Electoral period number.
        schuze: Session number; PENDING_SCHUZE (0) for a bill whose amendment
            document is out but whose 3rd reading has not been voted yet.
        bod: Agenda item number; the tisk number for a pending bill.
        ct: Tisk number (cislo tisku).
        tisk_nazev: Title of the tisk.
        steno_url: URL of the stenographic record page.
        amendments: List of parsed amendment votes.
        final_vote: The final passage vote (zákon jako celku), if found.
        bill_summary: LLM-generated Czech summary of the bill's amendment documents.
        bill_summary_en: LLM-generated English summary of the bill's amendment documents.
        parse_confidence: Parser confidence score (0.0–1.0).
        parse_warnings: List of parser warnings.
        amendment_tisk_ct1: CT1 of the amendment sub-tisk (e.g. 4 for tisk 410/4).
        amendment_tisk_idd: idd for direct PDF download of amendment sub-tisk.
        amendment_pdf_text: Full raw PDF text for bill-level summary.
        unlinked_amendment_count: Number of PDF-detected amendments that could
            not be linked to any recorded vote (steno parsing found no votes
            for this bill). 0 when all amendments are linked.
    """

    period: int
    schuze: int
    bod: int
    ct: int
    tisk_nazev: str = ""
    steno_url: str = ""
    amendments: list[AmendmentVote] = field(default_factory=list)
    final_vote: AmendmentVote | None = None
    parse_confidence: float = 1.0
    bill_summary: str = ""
    bill_summary_en: str = ""
    parse_warnings: list[str] = field(default_factory=list)
    amendment_tisk_ct1: int | None = None
    amendment_tisk_idd: int | None = None
    amendment_pdf_text: str = ""
    unlinked_amendment_count: int = 0

    @property
    def is_pending(self) -> bool:
        """True for a bill before its 3rd-reading vote (key ``(0, ct)``)."""
        return self.schuze == PENDING_SCHUZE

    @property
    def amendment_count(self) -> int:
        """Number of non-final amendments."""
        return len(self.amendments)

    @property
    def cross_party_count(self) -> int:
        """Number of amendments with submitters from multiple parties.

        Returns 0 if submitter IDs are not resolved.
        """
        return sum(1 for a in self.amendments if len(a.submitter_ids) > 1)
