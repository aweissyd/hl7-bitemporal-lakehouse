"""HL7 v2 parsing and escaping.

Field numbering follows the standard: for MSH, MSH-1 is the field separator itself and
MSH-2 the encoding characters, so ``msh.get(9)`` is the message type exactly as written in
the spec. Every other segment numbers its fields from 1 after the segment id.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, timezone


class HL7ParseError(ValueError):
    pass


@dataclass(frozen=True)
class Encoding:
    field: str = "|"
    component: str = "^"
    repetition: str = "~"
    escape: str = "\\"
    subcomponent: str = "&"

    @property
    def msh2(self) -> str:
        return f"{self.component}{self.repetition}{self.escape}{self.subcomponent}"


DEFAULT_ENCODING = Encoding()


def escape(text: str, enc: Encoding = DEFAULT_ENCODING) -> str:
    """Escape delimiter characters inside a value (escape char first, so it is not doubled)."""
    e = enc.escape
    out = text.replace(e, f"{e}E{e}")
    for ch, code in ((enc.field, "F"), (enc.component, "S"), (enc.subcomponent, "T"), (enc.repetition, "R")):
        out = out.replace(ch, f"{e}{code}{e}")
    return out


def unescape(text: str, enc: Encoding = DEFAULT_ENCODING) -> str:
    """Reverse HL7 escape sequences, including hex (\\Xhh\\) and line break (\\.br\\)."""
    e = enc.escape
    if e not in text:
        return text
    table = {"F": enc.field, "S": enc.component, "T": enc.subcomponent, "R": enc.repetition, "E": e, ".br": "\n"}
    out: list[str] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch != e:
            out.append(ch)
            i += 1
            continue
        j = text.find(e, i + 1)
        if j == -1:  # dangling escape: keep literally rather than dropping data
            out.append(text[i:])
            break
        code = text[i + 1 : j]
        if code in table:
            out.append(table[code])
        elif code.startswith("X") and len(code) > 1:
            try:
                out.append(bytes.fromhex(code[1:]).decode("latin-1"))
            except ValueError:
                out.append(text[i : j + 1])
        else:
            out.append(text[i : j + 1])  # unknown/vendor escape: preserve verbatim
        i = j + 1
    return "".join(out)


@dataclass
class Segment:
    id: str
    fields: list[str]
    enc: Encoding = DEFAULT_ENCODING

    def raw(self, n: int) -> str:
        return self.fields[n] if 0 <= n < len(self.fields) else ""

    def get(self, n: int, component: int = 1, repetition: int = 0, sub: int = 1) -> str:
        """Unescaped value of SEG-n.component[.sub], first repetition by default."""
        value = self.raw(n)
        if not value:
            return ""
        if self.id == "MSH" and n in (1, 2):
            return value
        reps = value.split(self.enc.repetition)
        if repetition >= len(reps):
            return ""
        comps = reps[repetition].split(self.enc.component)
        if component - 1 >= len(comps):
            return ""
        subs = comps[component - 1].split(self.enc.subcomponent)
        if sub - 1 >= len(subs):
            return ""
        return unescape(subs[sub - 1], self.enc)

    def repetitions(self, n: int) -> int:
        value = self.raw(n)
        return len(value.split(self.enc.repetition)) if value else 0


@dataclass
class Message:
    segments: list[Segment] = field(default_factory=list)
    enc: Encoding = DEFAULT_ENCODING

    def first(self, seg_id: str) -> Segment | None:
        return next((s for s in self.segments if s.id == seg_id), None)

    def all(self, seg_id: str) -> list[Segment]:
        return [s for s in self.segments if s.id == seg_id]

    @property
    def msh(self) -> Segment:
        seg = self.first("MSH")
        if seg is None:
            raise HL7ParseError("message has no MSH segment")
        return seg

    @property
    def control_id(self) -> str:
        return self.msh.get(10)

    @property
    def message_type(self) -> tuple[str, str]:
        return self.msh.get(9, 1), self.msh.get(9, 2)


def parse(text: str) -> Message:
    """Parse one HL7 v2 message. Accepts \\r, \\n or \\r\\n segment terminators (MLLP framing stripped)."""
    text = text.strip("\x0b\x1c\r\n ")
    if not text.startswith("MSH") or len(text) < 8:
        raise HL7ParseError("message must start with an MSH segment")
    fs = text[3]
    end = text.find(fs, 4)
    if end == -1:
        raise HL7ParseError("MSH-2 encoding characters are not terminated")
    chars = text[4:end]
    if len(chars) < 4:
        raise HL7ParseError(f"MSH-2 must hold 4 encoding characters, got {chars!r}")
    enc = Encoding(field=fs, component=chars[0], repetition=chars[1], escape=chars[2], subcomponent=chars[3])
    lines = [ln for ln in text.replace("\r\n", "\r").replace("\n", "\r").split("\r") if ln.strip()]
    segments: list[Segment] = []
    for line in lines:
        parts = line.split(fs)
        seg_id = parts[0]
        if len(seg_id) != 3 or not seg_id.isalnum():
            raise HL7ParseError(f"bad segment id {seg_id!r}")
        fields = [seg_id, fs, *parts[1:]] if seg_id == "MSH" else parts
        segments.append(Segment(seg_id, fields, enc))
    return Message(segments, enc)


def parse_ts(value: str) -> int | None:
    """HL7 DTM (YYYY[MM[DD[HH[MM[SS[.S]]]]]][+/-ZZZZ]) to epoch seconds, UTC when no offset is given."""
    if not value:
        return None
    tz = UTC
    for sign in ("+", "-"):
        if sign in value[8:]:
            idx = value.rindex(sign)
            off = value[idx + 1 :]
            if len(off) == 4 and off.isdigit():
                delta = timedelta(hours=int(off[:2]), minutes=int(off[2:]))
                tz = timezone(delta if sign == "+" else -delta)
            value = value[:idx]
            break
    value = value.split(".")[0]
    fmt = {4: "%Y", 6: "%Y%m", 8: "%Y%m%d", 10: "%Y%m%d%H", 12: "%Y%m%d%H%M", 14: "%Y%m%d%H%M%S"}.get(len(value))
    if fmt is None:
        raise HL7ParseError(f"bad HL7 timestamp {value!r}")
    return int(datetime.strptime(value, fmt).replace(tzinfo=tz).timestamp())


def format_ts(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, tz=UTC).strftime("%Y%m%d%H%M%S")
