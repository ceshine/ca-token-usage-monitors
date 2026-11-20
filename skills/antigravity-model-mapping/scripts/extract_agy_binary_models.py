"""Extract AntiGravity model ID-to-name mappings dynamically from the agy CLI ELF/Go binary.

This script locates all embedded model tables without hardcoded virtual addresses by parsing
ELF64 sections, .rela.dyn relocations, Go .go.module / pclntab symbols, protobuf enum wire
data, and embedded JSON model profiles.
"""

from __future__ import annotations

import re
import ast
import sys
import json
import math
import shutil
import struct
from pathlib import Path
from argparse import Namespace, ArgumentParser
from dataclasses import dataclass
from typing import Any

THINKING_LEVEL_NAMES: dict[int, str] = {
    1: "low",
    2: "medium",
    3: "high",
    7: "xhigh",
}

ANCHOR_DEFAULT_MODEL_SLUGS: dict[str, int] = {
    "gemini-2.5-flash": 312,
    "gemini-3-flash-preview": 1018,
    "gemini-3-pro-image": 1009,
    "claude-opus-4-6@default": 1026,
    "claude-sonnet-4-6@default": 1035,
    "ark-v4xs": 1188,
    "glm-5.2-fp8": 1250,
    "claude-opus-5-5-max": 1406,
}

DEFAULT_PARSER_PATH = (
    Path(__file__).resolve().parents[3]
    / "src"
    / "coding_agent_usage_monitors"
    / "antigravity_token_usage"
    / "ingestion"
    / "parser.py"
)


SHT_NOBITS = 8
EM_X86_64 = 62
PLACEHOLDER_ALIAS_RE: re.Pattern[str] = re.compile(r"^model_placeholder_m(\d+)$", re.IGNORECASE)


@dataclass(frozen=True)
class ElfSection:
    """Metadata for a single ELF64 section."""

    name: str
    sh_type: int
    vaddr: int
    foff: int
    size: int


@dataclass(frozen=True)
class GoFunction:
    """Entry/end virtual address and symbol name for a Go function from pclntab."""

    entry_pc: int
    end_pc: int
    name: str


class AgyBinary:
    """ELF64 + Go pclntab reader for the stripped agy CLI executable."""

    def __init__(self, binary_path: Path) -> None:
        """Load the agy ELF64 binary and parse sections, relocations, and Go functions.

        Args:
            binary_path (Path): Path to the agy ELF64 executable.

        Raises:
            ValueError: If the file is not a 64-bit little-endian ELF executable.
        """
        self.path = binary_path
        self.data = binary_path.read_bytes()
        if len(self.data) < 64 or self.data[:6] != b"\x7fELF\x02\x01":
            raise ValueError(f"Unsupported binary format (expected ELF64 little-endian): {binary_path}")

        self.e_machine: int = struct.unpack_from("<H", self.data, 18)[0]
        if self.e_machine != EM_X86_64:
            print(
                f"Warning: ELF e_machine={self.e_machine} is not x86-64 (62); "
                "x86-64 disassembly extractors will be skipped or incomplete.",
                file=sys.stderr,
            )

        self.sections: list[ElfSection] = []
        self.sec_map: dict[str, ElfSection] = {}
        self._parse_sections()
        self.relocs: dict[int, int] = self._parse_relative_relocs()
        self.funcs: list[GoFunction] = self._parse_go_functions()

    def _parse_sections(self) -> None:
        """Parse ELF64 section headers into self.sections and self.sec_map."""
        e_shoff = struct.unpack_from("<Q", self.data, 40)[0]
        e_shentsize, e_shnum, e_shstrndx = struct.unpack_from("<HHH", self.data, 58)
        shstr_off = struct.unpack_from("<Q", self.data, e_shoff + e_shstrndx * e_shentsize + 24)[0]

        for idx in range(e_shnum):
            off = e_shoff + idx * e_shentsize
            sh_name, sh_type, _sh_flags, sh_addr, sh_offset, sh_size = struct.unpack_from("<IIQQQQ", self.data, off)
            name_end = self.data.find(b"\x00", shstr_off + sh_name)
            name = self.data[shstr_off + sh_name : name_end].decode("utf-8", errors="replace")
            sec = ElfSection(name=name, sh_type=sh_type, vaddr=sh_addr, foff=sh_offset, size=sh_size)
            self.sections.append(sec)
            self.sec_map[name] = sec

    def _parse_relative_relocs(self) -> dict[int, int]:
        """Parse .rela.dyn relative relocations (R_X86_64_RELATIVE / R_AARCH64_RELATIVE).

        Returns:
            dict[int, int]: Mapping from relocated virtual address to target addend virtual address.
        """
        rela_sec = self.sec_map.get(".rela.dyn")
        if rela_sec is None:
            return {}
        relocs: dict[int, int] = {}
        for off in range(rela_sec.foff, rela_sec.foff + rela_sec.size, 24):
            r_offset, r_info, r_addend = struct.unpack_from("<QQq", self.data, off)
            r_type = r_info & 0xFFFFFFFF
            if r_type in (8, 1027):
                relocs[r_offset] = r_addend
        return relocs

    def vaddr_to_foff(self, vaddr: int) -> int | None:
        """Convert a virtual address to its file offset, excluding SHT_NOBITS sections.

        Args:
            vaddr (int): Virtual address inside a file-backed loaded section.

        Returns:
            int | None: File byte offset, or None if outside file-backed allocated sections.
        """
        for sec in self.sections:
            if sec.sh_type == SHT_NOBITS:
                continue
            if sec.vaddr and sec.vaddr <= vaddr < sec.vaddr + sec.size:
                return sec.foff + (vaddr - sec.vaddr)
        return None

    def read_u32(self, vaddr: int) -> int | None:
        """Read a little-endian uint32 at a virtual address.

        Args:
            vaddr (int): Virtual address to read.

        Returns:
            int | None: Unpacked uint32 value, or None if unreadable.
        """
        foff = self.vaddr_to_foff(vaddr)
        if foff is None or foff + 4 > len(self.data):
            return None
        return struct.unpack_from("<I", self.data, foff)[0]

    def read_i32(self, vaddr: int) -> int | None:
        """Read a little-endian int32 at a virtual address.

        Args:
            vaddr (int): Virtual address to read.

        Returns:
            int | None: Unpacked int32 value, or None if unreadable.
        """
        foff = self.vaddr_to_foff(vaddr)
        if foff is None or foff + 4 > len(self.data):
            return None
        return struct.unpack_from("<i", self.data, foff)[0]

    def read_u64(self, vaddr: int) -> int | None:
        """Read a little-endian uint64 at a virtual address.

        Args:
            vaddr (int): Virtual address to read.

        Returns:
            int | None: Unpacked uint64 value, or None if unreadable.
        """
        foff = self.vaddr_to_foff(vaddr)
        if foff is None or foff + 8 > len(self.data):
            return None
        return struct.unpack_from("<Q", self.data, foff)[0]

    def read_ptr(self, vaddr: int) -> int | None:
        """Read a pointer at vaddr, preferring PIE .rela.dyn relocation addend when present.

        Args:
            vaddr (int): Virtual address holding the pointer.

        Returns:
            int | None: Resolved pointer target virtual address, or None.
        """
        if vaddr in self.relocs:
            return self.relocs[vaddr]
        val = self.read_u64(vaddr)
        return val if val else None

    def read_go_string(self, vaddr: int, max_len: int = 256) -> str | None:
        """Read a Go string header ({ptr, len}) stored at vaddr.

        Args:
            vaddr (int): Virtual address of the 16-byte Go string header.
            max_len (int, optional): Maximum valid string byte length. Defaults to 256.

        Returns:
            str | None: Decoded printable UTF-8 string, or None if invalid.
        """
        ptr = self.read_ptr(vaddr)
        slen = self.read_u64(vaddr + 8)
        if ptr is None or slen is None or not (0 < slen <= max_len):
            return None
        foff = self.vaddr_to_foff(ptr)
        if foff is None or foff + slen > len(self.data):
            return None
        try:
            text = self.data[foff : foff + slen].decode("utf-8")
        except UnicodeDecodeError:
            return None
        return text if text.isprintable() else None

    def read_rodata_slice(self, vaddr: int, length: int) -> str | None:
        """Read a UTF-8 string of known length directly from a virtual address.

        Args:
            vaddr (int): Virtual address of string bytes.
            length (int): Exact byte length of string.

        Returns:
            str | None: Decoded printable UTF-8 string, or None if invalid.
        """
        if not (0 < length <= 256):
            return None
        foff = self.vaddr_to_foff(vaddr)
        if foff is None or foff + length > len(self.data):
            return None
        try:
            text = self.data[foff : foff + length].decode("utf-8")
        except UnicodeDecodeError:
            return None
        return text if text.isprintable() else None

    def _parse_go_functions(self) -> list[GoFunction]:
        """Parse Go 1.20+ pclntab via .gopclntab or .go.module to recover function ranges.

        Returns:
            list[GoFunction]: Sorted list of Go functions with exact virtual address bounds.
        """
        text_sec = self.sec_map.get(".text")
        if text_sec is None:
            return []

        pch_vaddr: int | None = None
        text_start: int | None = None

        if ".gopclntab" in self.sec_map:
            pch_vaddr = self.sec_map[".gopclntab"].vaddr
        elif ".go.module" in self.sec_map:
            gm = self.sec_map[".go.module"]
            pch_vaddr = self.read_ptr(gm.vaddr)
            # Find exact textStart (moduledata.minpc / moduledata.text) pointing into .text
            for off in range(8, gm.size, 8):
                ptr = self.read_ptr(gm.vaddr + off)
                if ptr is not None and text_sec.vaddr <= ptr < text_sec.vaddr + text_sec.size:
                    text_start = ptr
                    break

        if pch_vaddr is None:
            return []
        pch_foff = self.vaddr_to_foff(pch_vaddr)
        if pch_foff is None:
            return []

        magic = struct.unpack_from("<I", self.data, pch_foff)[0]
        if magic not in (0xFFFFFFF1, 0xFFFFFFF0):
            return []

        nfunc, _nfiles, raw_text_start, funcname_off, _cu_off, _filetab_off, _pctab_off, pcln_off = struct.unpack_from(
            "<QQQQQQQQ", self.data, pch_foff + 8
        )
        if text_start is None:
            text_start = self.read_ptr(pch_vaddr + 24) or raw_text_start or text_sec.vaddr

        ftab_foff = pch_foff + pcln_off
        funcnames_foff = pch_foff + funcname_off
        raw_entries: list[tuple[int, str]] = []
        for idx in range(nfunc):
            entry_off, finfo_off = struct.unpack_from("<II", self.data, ftab_foff + idx * 8)
            name_off = struct.unpack_from("<i", self.data, ftab_foff + finfo_off + 4)[0]
            end_name = self.data.find(b"\x00", funcnames_foff + name_off)
            fname = self.data[funcnames_foff + name_off : end_name].decode("utf-8", errors="replace")
            raw_entries.append((text_start + entry_off, fname))

        funcs: list[GoFunction] = []
        for idx, (entry_pc, fname) in enumerate(raw_entries):
            if idx + 1 < len(raw_entries):
                end_pc = raw_entries[idx + 1][0]
            else:
                end_pc = text_sec.vaddr + text_sec.size
            funcs.append(GoFunction(entry_pc=entry_pc, end_pc=end_pc, name=fname))
        return funcs

    def find_funcs(self, substring: str) -> list[GoFunction]:
        """Return all Go functions whose symbol name contains substring.

        Args:
            substring (str): Case-sensitive substring to match in function names.

        Returns:
            list[GoFunction]: Matching GoFunction entries.
        """
        return [fn for fn in self.funcs if substring in fn.name]

    def section_of(self, vaddr: int) -> str | None:
        """Return the section name containing vaddr, or None.

        Args:
            vaddr (int): Virtual address to classify.

        Returns:
            str | None: Section name or None.
        """
        for sec in self.sections:
            if sec.vaddr and sec.vaddr <= vaddr < sec.vaddr + sec.size:
                return sec.name
        return None

    def scan_rip_leas(self, start_pc: int, end_pc: int) -> list[tuple[int, int, int]]:
        """Scan x86-64 RIP-relative LEA instructions inside [start_pc, end_pc).

        Args:
            start_pc (int): Start virtual address in .text.
            end_pc (int): End virtual address in .text.

        Returns:
            list[tuple[int, int, int]]: List of (insn_pc, dst_reg_code, target_vaddr) tuples.
        """
        foff = self.vaddr_to_foff(start_pc)
        if foff is None or end_pc <= start_pc:
            return []
        chunk = self.data[foff : foff + (end_pc - start_pc)]
        hits: list[tuple[int, int, int]] = []
        idx = 0
        limit = len(chunk) - 7
        while idx <= limit:
            rex = chunk[idx]
            if rex in (0x48, 0x4C) and chunk[idx + 1] == 0x8D and (chunk[idx + 2] & 0xC7) == 0x05:
                disp = struct.unpack_from("<i", chunk, idx + 3)[0]
                reg = ((rex & 0x04) << 1) | ((chunk[idx + 2] >> 3) & 0x07)
                target = start_pc + idx + 7 + disp
                hits.append((start_pc + idx, reg, target))
                idx += 7
            else:
                idx += 1
        return hits


def _read_varint(buf: bytes, pos: int) -> tuple[int, int]:
    """Decode an unsigned protobuf LEB128 varint starting at pos.

    Args:
        buf (bytes): Input byte buffer.
        pos (int): Starting byte index.

    Returns:
        tuple[int, int]: (decoded_integer, next_byte_index).

    Raises:
        ValueError: On truncated or overflowed varint.
    """
    value = 0
    shift = 0
    buf_len = len(buf)
    for _ in range(10):
        if pos >= buf_len:
            raise ValueError("Truncated protobuf varint")
        byte = buf[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return value, pos
        shift += 7
    raise ValueError("Overflowed protobuf varint")


def extract_model_enum(binary: AgyBinary) -> dict[int, str]:
    """Extract the codeium_common_pb.Model protobuf enum from embedded descriptors.

    Args:
        binary (AgyBinary): Loaded agy binary.

    Returns:
        dict[int, str]: Mapping from numeric Model ID to protobuf enum name.
    """
    anchor = b"\n\x11MODEL_UNSPECIFIED\x10\x00"
    pos = binary.data.find(anchor)
    if pos < 2:
        return {}

    idx = pos - 2
    if binary.data[idx] != 0x12:
        return {}

    enum_vals: dict[int, str] = {}
    buf = binary.data
    buf_len = len(buf)
    while idx < buf_len and buf[idx] == 0x12:
        idx += 1
        try:
            msg_len, idx = _read_varint(buf, idx)
        except ValueError:
            break
        end_msg = idx + msg_len
        if end_msg > buf_len:
            break
        name: str | None = None
        num: int | None = None
        while idx < end_msg:
            try:
                tag, idx = _read_varint(buf, idx)
                fnum, wtype = tag >> 3, tag & 7
                if fnum == 1 and wtype == 2:
                    slen, idx = _read_varint(buf, idx)
                    if idx + slen > end_msg:
                        break
                    name = buf[idx : idx + slen].decode("utf-8", errors="replace")
                    idx += slen
                elif fnum == 2 and wtype == 0:
                    num, idx = _read_varint(buf, idx)
                elif wtype == 0:
                    _, idx = _read_varint(buf, idx)
                elif wtype == 1:
                    if idx + 8 > end_msg:
                        break
                    idx += 8
                elif wtype == 2:
                    slen, idx = _read_varint(buf, idx)
                    if idx + slen > end_msg:
                        break
                    idx += slen
                elif wtype == 5:
                    if idx + 4 > end_msg:
                        break
                    idx += 4
                else:
                    break
            except ValueError:
                break
        if name is not None and num is not None:
            enum_vals[num] = name
        idx = end_msg
    return enum_vals


def extract_defaultmodels_table(binary: AgyBinary) -> dict[int, dict[str, str | None]]:
    """Dynamically locate and dump the static defaultmodels ModelInfo struct array in .data.

    Uses well-known anchor slugs to auto-detect struct stride and the relative offset of
    the numeric model_id field, surviving future ModelInfo struct layout changes.

    Args:
        binary (AgyBinary): Loaded agy binary.

    Returns:
        dict[int, dict[str, str | None]]: Mapping of model_id -> {"slug": ..., "display_name": ...}.
    """
    data_sec = binary.sec_map.get(".data")
    ro_sec = binary.sec_map.get(".rodata")
    if data_sec is None or ro_sec is None:
        return {}

    # Locate .data Go string headers targeting .rodata whose exact string matches a known anchor slug
    anchor_hits: list[tuple[int, str, int]] = []
    for vaddr, target in binary.relocs.items():
        if not (data_sec.vaddr <= vaddr < data_sec.vaddr + data_sec.size):
            continue
        if not (ro_sec.vaddr <= target < ro_sec.vaddr + ro_sec.size):
            continue
        slug = binary.read_go_string(vaddr, max_len=64)
        if slug is not None and slug in ANCHOR_DEFAULT_MODEL_SLUGS:
            anchor_hits.append((vaddr, slug, ANCHOR_DEFAULT_MODEL_SLUGS[slug]))

    if len(anchor_hits) < 2:
        return {}

    anchor_hits.sort(key=lambda item: item[0])
    # Filter to the densest cluster (within 64 KiB)
    cluster: list[tuple[int, str, int]] = []
    for i, item in enumerate(anchor_hits):
        group = [x for x in anchor_hits[i:] if x[0] - item[0] < 65536]
        if len(group) > len(cluster):
            cluster = group
    if len(cluster) < 2:
        return {}

    # Detect non-positive relative offset from slug field back to uint32 model_id field
    id_rel_offset: int | None = None
    for candidate_rel in range(-0x80, 1, 4):
        if all(binary.read_u32(vaddr + candidate_rel) == expected_id for vaddr, _slug, expected_id in cluster):
            id_rel_offset = candidate_rel
            break
    if id_rel_offset is None:
        return {}

    # Infer struct stride as the GCD of inter-entry distances across matched anchors
    diffs = [cluster[i + 1][0] - cluster[i][0] for i in range(len(cluster) - 1) if cluster[i + 1][0] > cluster[i][0]]
    stride = math.gcd(*diffs)
    if stride < 0x40 or stride > 0x400:
        return {}

    # Anchor struct base on the model_id field and compute the non-negative slug field offset
    base_anchor_vaddr = cluster[0][0] + id_rel_offset
    slug_field_off = -id_rel_offset
    if not (0 <= slug_field_off < stride):
        return {}

    # Walk backward to start of contiguous ModelInfo array
    start_vaddr = base_anchor_vaddr
    while start_vaddr - stride >= data_sec.vaddr:
        cand = start_vaddr - stride
        mid = binary.read_u32(cand)
        if mid is None or not (1 <= mid <= 5000):
            break
        start_vaddr = cand

    results: dict[int, dict[str, str | None]] = {}
    cur = start_vaddr
    while cur + stride <= data_sec.vaddr + data_sec.size:
        mid = binary.read_u32(cur)
        if mid is None or not (1 <= mid <= 5000):
            break
        slug = binary.read_go_string(cur + slug_field_off)
        display_name: str | None = None
        for off in range(0, stride, 8):
            if off == slug_field_off:
                continue
            cand_str = binary.read_go_string(cur + off)
            if cand_str and any(ch.isupper() for ch in cand_str) and " " in cand_str:
                display_name = cand_str
                break
        results[mid] = {"slug": slug, "display_name": display_name}
        cur += stride
    return results


def _slugify_gemini_display_name(display_name: str, effort: str) -> str:
    """Convert a Gemini family display name and effort level to canonical slug form.

    Args:
        display_name (str): Family display name (e.g., "Gemini 4 Neon").
        effort (str): Thinking effort level ("low", "medium", "high", "xhigh").

    Returns:
        str: Canonical effort-qualified slug (e.g., "gemini-4-neon-high").
    """
    return f"{display_name.strip().lower().replace(' ', '-')}-{effort}"


def extract_defaultmodels_gemini_helpers(binary: AgyBinary) -> dict[int, dict[str, str]]:
    """Extract thinking-level -> model_id mappings from defaultmodels.Gemini* helpers.

    Supports both inline switch chains (`cmp ecx, level; mov edx, imm32`) and .rodata
    lookup tables indexed by `thinking_level - 1` (guarded by a `bt` bitmask).

    Args:
        binary (AgyBinary): Loaded agy binary.

    Returns:
        dict[int, dict[str, str]]: Mapping of model_id -> {"slug", "display_name", "source_func"}.
    """
    results: dict[int, dict[str, str]] = {}
    helpers = [
        fn
        for fn in binary.find_funcs("jetski/models/defaults/defaultmodels.Gemini")
        if not fn.name.endswith("GeminiModelInfo")
    ]
    for fn in helpers:
        foff = binary.vaddr_to_foff(fn.entry_pc)
        if foff is None:
            continue
        chunk = binary.data[foff : foff + (fn.end_pc - fn.entry_pc)]

        # 1. Extract display name passed to GeminiModelInfo (LEA rax, [rip+...] paired with mov ebx, len)
        display_name: str | None = None
        ro_leas = [
            (pc, reg, target)
            for pc, reg, target in binary.scan_rip_leas(fn.entry_pc, fn.end_pc)
            if binary.section_of(target) == ".rodata"
        ]
        # Find mov ebx, imm32 (bb xx xx xx xx) near a rodata LEA into rax (reg=0)
        for pc, reg, target in ro_leas:
            if reg != 0:
                continue
            rel = pc - fn.entry_pc
            window = chunk[max(0, rel - 16) : min(len(chunk), rel + 16)]
            m_len = re.search(rb"\xbb(.)\x00\x00\x00", window, re.DOTALL)
            if m_len:
                slen = m_len.group(1)[0]
                cand = binary.read_rodata_slice(target, slen)
                if cand and cand.startswith("Gemini "):
                    display_name = cand
                    break

        if not display_name:
            continue

        # 2a. Check for inline switch: cmp ecx, <level> (83 f9 <lvl>) followed shortly by mov edx, <imm32> (ba .. .. .. ..)
        found_any = False
        for m in re.finditer(rb"\x83\xf9([\x01-\x07])(.{0,12}?)\xba(.{4})", chunk, re.DOTALL):
            level = m.group(1)[0]
            mid = struct.unpack("<I", m.group(3))[0]
            effort = THINKING_LEVEL_NAMES.get(level)
            if effort and 100 <= mid <= 5000:
                results[mid] = {
                    "slug": _slugify_gemini_display_name(display_name, effort),
                    "display_name": f"{display_name} ({effort.capitalize() if effort != 'xhigh' else 'XHigh'})",
                    "source_func": fn.name.rsplit(".", 1)[-1],
                }
                found_any = True

        if found_any:
            continue

        # 2b. Check for .rodata int32 lookup table indexed by (thinking_level - 1)
        # Pattern: LEA r9 (reg=9), [rip+disp32] pointing to .rodata array of int32s
        for _pc, reg, target in ro_leas:
            if reg == 0:
                continue
            # Check entries at indices 0..6 (corresponding to levels 1..7)
            valid_entries: list[tuple[int, int]] = []
            for level, effort in THINKING_LEVEL_NAMES.items():
                val = binary.read_i32(target + (level - 1) * 4)
                if val is not None and 1000 <= val <= 5000:
                    valid_entries.append((level, val))
            if len(valid_entries) >= 3:
                for level, mid in valid_entries:
                    effort = THINKING_LEVEL_NAMES[level]
                    label_effort = "XHigh" if effort == "xhigh" else effort.capitalize()
                    results[mid] = {
                        "slug": _slugify_gemini_display_name(display_name, effort),
                        "display_name": f"{display_name} ({label_effort})",
                        "source_func": fn.name.rsplit(".", 1)[-1],
                    }
                break
    return results


def _extract_rcx_loop_bound(chunk: bytes) -> int | None:
    """Extract a `cmp rcx, N` (imm8 or imm32) loop bound from x86-64 machine code.

    Args:
        chunk (bytes): Function machine code bytes.

    Returns:
        int | None: Parsed loop bound in [5, 500], or None if not found.
    """
    m8 = re.search(rb"\x48\x83\xf9([\x05-\x7f])", chunk)
    if m8:
        return m8.group(1)[0]
    m32 = re.search(rb"\x48\x81\xf9(.{4})", chunk, re.DOTALL)
    if m32:
        cand = struct.unpack("<I", m32.group(1))[0]
        if 5 <= cand <= 500:
            return cand
    return None


def extract_geminimodels_slug_map(binary: AgyBinary) -> dict[int, list[str]]:
    """Extract the parallel [N]int32 <-> [N]string map from geminimodels.map.init.*.

    Args:
        binary (AgyBinary): Loaded agy binary.

    Returns:
        dict[int, list[str]]: Mapping from numeric model_id to list of canonical slugs.
    """
    init_funcs = binary.find_funcs("jetski/models/geminimodels/geminimodels.map.init.")
    for fn in init_funcs:
        foff = binary.vaddr_to_foff(fn.entry_pc)
        if foff is None:
            continue
        chunk = binary.data[foff : foff + (fn.end_pc - fn.entry_pc)]
        leas = binary.scan_rip_leas(fn.entry_pc, fn.end_pc)
        ro_targets = [t for _pc, _reg, t in leas if binary.section_of(t) == ".rodata"]
        relro_targets = [t for _pc, _reg, t in leas if binary.section_of(t) == ".data.rel.ro"]
        if not ro_targets or not relro_targets:
            continue

        count = _extract_rcx_loop_bound(chunk)
        if count is None:
            continue

        for ids_vaddr in ro_targets:
            # Verify first several int32s look like Model enum IDs
            sample_ids = [binary.read_i32(ids_vaddr + i * 4) for i in range(min(5, count))]
            if not all(v is not None and 100 <= v <= 5000 for v in sample_ids):
                continue
            for strs_vaddr in relro_targets:
                sample_strs = [binary.read_go_string(strs_vaddr + i * 16) for i in range(min(5, count))]
                if not all(s and "gemini" in s for s in sample_strs):
                    continue
                mapping: dict[int, list[str]] = {}
                for idx in range(count):
                    mid = binary.read_i32(ids_vaddr + idx * 4)
                    slug = binary.read_go_string(strs_vaddr + idx * 16)
                    if mid is not None and slug is not None:
                        mapping.setdefault(mid, []).append(slug)
                return mapping
    return {}


def extract_codeassist_display_names(binary: AgyBinary) -> dict[str, dict[str, str]]:
    """Extract slug -> (base_slug, display_name) mappings from codeassistclient.map.init.*.

    Args:
        binary (AgyBinary): Loaded agy binary.

    Returns:
        dict[str, dict[str, str]]: Mapping from slug to {"base_slug", "display_name"}.
    """
    init_funcs = binary.find_funcs("code_assist_client/codeassistclient.map.init.")
    for fn in init_funcs:
        foff = binary.vaddr_to_foff(fn.entry_pc)
        if foff is None:
            continue
        chunk = binary.data[foff : foff + (fn.end_pc - fn.entry_pc)]
        count = _extract_rcx_loop_bound(chunk)
        if count is None:
            continue
        relro_targets = [
            t for _pc, _reg, t in binary.scan_rip_leas(fn.entry_pc, fn.end_pc) if binary.section_of(t) == ".data.rel.ro"
        ]
        # Look for one [N]string (stride 16) and one [N]{string, string} (stride 32)
        slug_tbl: int | None = None
        pair_tbl: int | None = None
        for t in relro_targets:
            s0 = binary.read_go_string(t)
            s1 = binary.read_go_string(t + 16)
            s2 = binary.read_go_string(t + 32)
            if not (s0 and s1 and s2):
                continue
            if " " in s1 and " " not in s0 and " " not in s2:
                pair_tbl = t
            elif " " not in s0 and " " not in s1 and ("gemini" in s0 or "claude" in s0):
                slug_tbl = t
        if slug_tbl is not None and pair_tbl is not None:
            result: dict[str, dict[str, str]] = {}
            for idx in range(count):
                slug = binary.read_go_string(slug_tbl + idx * 16)
                base_slug = binary.read_go_string(pair_tbl + idx * 32)
                display_name = binary.read_go_string(pair_tbl + idx * 32 + 16)
                if slug and base_slug and display_name:
                    result[slug] = {"base_slug": base_slug, "display_name": display_name}
            return result
    return {}


def extract_cli_backend_aliases(binary: AgyBinary) -> dict[str, tuple[str, str]]:
    """Extract orchestrator and legacy alias pairs from cli/backend.map.init.*.

    Args:
        binary (AgyBinary): Loaded agy binary.

    Returns:
        dict[str, tuple[str, str]]: Mapping from internal slug to (label_or_base, variant_or_effort).
    """
    aliases: dict[str, tuple[str, str]] = {}
    for fn in binary.find_funcs("jetski/cli/backend/backend.map.init."):
        foff = binary.vaddr_to_foff(fn.entry_pc)
        if foff is None:
            continue
        chunk = binary.data[foff : foff + (fn.end_pc - fn.entry_pc)]

        # Collect (pc, string) for every rodata LEA paired with a nearby immediate length
        # Pattern in mapassign_faststr: LEA rcx, [rip+...] + mov edi, <len> (bf <u32>)
        # Value strings: mov qword [rax+8], <len1>; mov qword [rax+18], <len2>; LEA rdx, [rip+...]
        leas = [
            (pc, reg, target)
            for pc, reg, target in binary.scan_rip_leas(fn.entry_pc, fn.end_pc)
            if binary.section_of(target) == ".rodata"
        ]
        entries: list[tuple[int, int, str]] = []
        for pc, reg, target in leas:
            rel = pc - fn.entry_pc
            # Key string uses rcx (reg=1) followed immediately by mov edi, len (bf .. .. .. ..)
            if reg == 1 and rel + 12 <= len(chunk) and chunk[rel + 7] == 0xBF:
                slen = struct.unpack_from("<I", chunk, rel + 8)[0]
                text = binary.read_rodata_slice(target, slen)
                if text:
                    entries.append((pc, 1, text))
            elif reg in (1, 2):
                # Value string loaded into rdx (or rcx for the final entry before global store)
                entries.append((pc, 2, hex(target)))

        # Pair each key (reg=1) with the next two value string LEAs (reg=2)
        key_indices = [i for i, item in enumerate(entries) if item[1] == 1]
        for ki_pos, ei in enumerate(key_indices):
            key_pc, _, key_str = entries[ei]
            next_key_pc = entries[key_indices[ki_pos + 1]][0] if ki_pos + 1 < len(key_indices) else fn.end_pc
            sub = chunk[key_pc - fn.entry_pc : next_key_pc - fn.entry_pc]
            m_len1 = re.search(rb"\x48\xc7\x40\x08(.{4})", sub, re.DOTALL)
            m_len2 = re.search(rb"\x48\xc7\x40\x18(.{4})", sub, re.DOTALL)
            val_targets = [int(item[2], 16) for item in entries[ei + 1 :] if item[0] < next_key_pc and item[1] == 2]
            if m_len1 and m_len2 and len(val_targets) >= 2:
                len1 = struct.unpack("<I", m_len1.group(1))[0]
                len2 = struct.unpack("<I", m_len2.group(1))[0]
                v1 = binary.read_rodata_slice(val_targets[0], len1)
                v2 = binary.read_rodata_slice(val_targets[1], len2)
                if v1 and v2:
                    aliases[key_str] = (v1, v2)
    return aliases


def extract_embedded_json_profiles(binary: AgyBinary) -> dict[str, Any]:
    """Extract the embedded experiment-config JSON (`models` -> `model_profiles`).

    Args:
        binary (AgyBinary): Loaded agy binary.

    Returns:
        dict[str, Any]: Dictionary with keys "models" (enum_name -> profile_name) and
            "profile_flags" (profile_name -> list of flag keys).
    """
    marker = b'"model_profiles":'
    pos = binary.data.find(marker)
    if pos == -1:
        return {"models": {}, "profile_flags": {}}

    # Walk backward to the start of the enclosing NUL-delimited embedded file
    block_start = binary.data.rfind(b"\x00", 0, pos) + 1
    block_end = binary.data.find(b"\x00", pos)
    if block_end == -1:
        block_end = len(binary.data)

    text = binary.data[block_start:block_end].decode("utf-8", errors="replace")
    decoder = json.JSONDecoder()
    cur = 0
    while cur < len(text):
        brace = text.find("{", cur)
        if brace == -1:
            break
        try:
            obj, next_cur = decoder.raw_decode(text, brace)
        except json.JSONDecodeError:
            cur = brace + 1
            continue
        if isinstance(obj, dict) and "models" in obj and "model_profiles" in obj:
            models_map = obj.get("models", {})
            profiles_raw = obj.get("model_profiles", {})
            profile_flags = {k: sorted(v.keys()) for k, v in profiles_raw.items() if isinstance(v, dict)}
            return {"models": models_map, "profile_flags": profile_flags}
        cur = next_cur
    return {"models": {}, "profile_flags": {}}


def load_parser_maps(parser_path: Path) -> tuple[dict[int, str], dict[str, str]]:
    """Parse NUMERIC_MODEL_MAP and BASE_ALIASES from parser.py via AST without importing.

    Args:
        parser_path (Path): Path to antigravity_token_usage/ingestion/parser.py.

    Returns:
        tuple[dict[int, str], dict[str, str]]: (NUMERIC_MODEL_MAP, BASE_ALIASES).
    """
    tree = ast.parse(parser_path.read_text(encoding="utf-8"))
    numeric_map: dict[int, str] = {}
    base_aliases: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            if node.target.id == "NUMERIC_MODEL_MAP":
                numeric_map = ast.literal_eval(node.value)
            elif node.target.id == "BASE_ALIASES":
                base_aliases = ast.literal_eval(node.value)
    return numeric_map, base_aliases


def build_combined_report(binary: AgyBinary) -> dict[str, Any]:
    """Run all six binary extractors and combine into a structured summary.

    Args:
        binary (AgyBinary): Loaded agy binary.

    Returns:
        dict[str, Any]: Full extracted metadata dictionary.
    """
    enum_map = extract_model_enum(binary)
    default_models = extract_defaultmodels_table(binary)
    gemini_helpers = extract_defaultmodels_gemini_helpers(binary)
    gemini_slugs = extract_geminimodels_slug_map(binary)
    display_names = extract_codeassist_display_names(binary)
    backend_aliases = extract_cli_backend_aliases(binary)
    json_profiles = extract_embedded_json_profiles(binary)

    all_builtin_ids = sorted(set(default_models) | set(gemini_helpers) | set(gemini_slugs))
    builtin_entries: dict[int, dict[str, Any]] = {}
    for mid in all_builtin_ids:
        ename = enum_map.get(mid)
        entry: dict[str, Any] = {
            "model_id": mid,
            "enum_name": ename,
        }
        if mid in default_models:
            entry["defaultmodels"] = default_models[mid]
        if mid in gemini_helpers:
            entry["gemini_helper"] = gemini_helpers[mid]
        if mid in gemini_slugs:
            entry["geminimodels_slugs"] = gemini_slugs[mid]
        if ename and ename in json_profiles["models"]:
            entry["json_profile"] = json_profiles["models"][ename]
        builtin_entries[mid] = entry

    # Build profile clusters: profile_name -> list of (model_id, enum_name, known_hint)
    enum_name_to_id = {v: k for k, v in enum_map.items()}
    profile_clusters: dict[str, dict[str, Any]] = {}
    for ename, profile in sorted(json_profiles["models"].items()):
        mid = enum_name_to_id.get(ename)
        cluster = profile_clusters.setdefault(
            profile,
            {
                "flags": json_profiles["profile_flags"].get(profile, []),
                "members": [],
            },
        )
        hint: str | None = None
        if mid is not None:
            if mid in gemini_helpers:
                hint = gemini_helpers[mid]["slug"]
            elif mid in gemini_slugs:
                hint = gemini_slugs[mid][0]
            elif mid in default_models and default_models[mid]["slug"]:
                hint = default_models[mid]["slug"]
        cluster["members"].append({"model_id": mid, "enum_name": ename, "builtin_hint": hint})

    return {
        "binary_path": str(binary.path),
        "enum_count": len(enum_map),
        "max_enum_id": max(enum_map) if enum_map else None,
        "enum_map": enum_map,
        "builtin_models": builtin_entries,
        "display_names": display_names,
        "backend_aliases": {k: list(v) for k, v in backend_aliases.items()},
        "profile_clusters": profile_clusters,
    }


def _print_single_id_lookup(report: dict[str, Any], target_ids: list[int], parser_map: dict[int, str] | None) -> None:
    """Print detailed diagnostics across all 6 binary sources for specific numeric IDs.

    Args:
        report (dict[str, Any]): Output of build_combined_report.
        target_ids (list[int]): Numeric model IDs to inspect.
        parser_map (dict[int, str] | None): Optional NUMERIC_MODEL_MAP from parser.py.
    """
    enum_map: dict[int, str] = report["enum_map"]
    builtin: dict[int, dict[str, Any]] = report["builtin_models"]
    clusters: dict[str, dict[str, Any]] = report["profile_clusters"]

    for mid in target_ids:
        ename = enum_map.get(mid)
        print(f"=== Model ID {mid} ===")
        print(f"  protobuf enum : {ename or '<not in enum>'}")
        if mid >= 1000:
            print(f"  placeholder   : model_placeholder_m{mid - 1000}")
        if parser_map is not None:
            print(f"  parser.py     : {parser_map.get(mid, '<unmapped>')}")
        if mid in builtin:
            entry = builtin[mid]
            if "defaultmodels" in entry:
                print(f"  defaultmodels : {entry['defaultmodels']}")
            if "gemini_helper" in entry:
                print(f"  gemini_helper : {entry['gemini_helper']}")
            if "geminimodels_slugs" in entry:
                print(f"  geminimodels  : {entry['geminimodels_slugs']}")
        else:
            print("  built-in table: <not in static defaultmodels/geminimodels tables>")

        # Find profile cluster membership
        matched_profile = None
        for pname, pdata in clusters.items():
            if any(m["enum_name"] == ename for m in pdata["members"]):
                matched_profile = (pname, pdata)
                break
        if matched_profile is not None:
            pname, pdata = matched_profile
            is_orch = "plan-execute-config" in pdata["flags"]
            peers = [
                f"{m['model_id']}({m['builtin_hint'] or m['enum_name']})"
                for m in pdata["members"]
                if m["model_id"] != mid
            ]
            print(f"  json profile  : {pname} (orchestrator_flag={is_orch})")
            print(f"  profile peers : {', '.join(peers[:12])}")


def _print_diff_parser(report: dict[str, Any], parser_path: Path) -> None:
    """Compare extracted binary mappings against parser.py's NUMERIC_MODEL_MAP and BASE_ALIASES.

    Args:
        report (dict[str, Any]): Output of build_combined_report.
        parser_path (Path): Path to parser.py.
    """
    numeric_map, base_aliases = load_parser_maps(parser_path)
    enum_map: dict[int, str] = report["enum_map"]
    builtin: dict[int, dict[str, Any]] = report["builtin_models"]
    clusters: dict[str, dict[str, Any]] = report["profile_clusters"]

    enum_to_profile: dict[str, tuple[str, list[str]]] = {}
    for pname, pdata in clusters.items():
        for member in pdata["members"]:
            enum_to_profile[member["enum_name"]] = (pname, pdata["flags"])

    reconstructed_builtin = 0
    server_assigned: list[tuple[int, str, str | None, str | None, bool]] = []

    print(f"Comparing agy binary ({report['binary_path']}) against {parser_path}")
    print(f"parser.py NUMERIC_MODEL_MAP entries: {len(numeric_map)} | BASE_ALIASES entries: {len(base_aliases)}\n")

    print("--- Reconstructed directly from agy binary ---")
    for mid, code in sorted(numeric_map.items()):
        ename = enum_map.get(mid, "?")
        is_named_enum = not ename.startswith("MODEL_PLACEHOLDER_") and ename != "?"
        if mid in builtin or is_named_enum:
            reconstructed_builtin += 1
            parts: list[str] = []
            if is_named_enum:
                parts.append(f"enum={ename}")
            entry = builtin.get(mid, {})
            if "defaultmodels" in entry:
                dm = entry["defaultmodels"]
                parts.append(f"defaultmodels=({dm['slug']!r}, {dm['display_name']!r})")
            if "gemini_helper" in entry:
                parts.append(f"helper={entry['gemini_helper']['slug']!r}")
            if "geminimodels_slugs" in entry:
                parts.append(f"geminimodels={entry['geminimodels_slugs']}")
            print(f"  {mid:4d} -> {code:32s} | {' ; '.join(parts)}")
        else:
            prof_info = enum_to_profile.get(ename)
            pname = prof_info[0] if prof_info else None
            is_orch = bool(prof_info and "plan-execute-config" in prof_info[1])
            server_assigned.append((mid, code, ename, pname, is_orch))

    print(f"\nBuilt-in reconstructed: {reconstructed_builtin}/{len(numeric_map)}")
    print(f"\n--- Server-assigned / gateway IDs in parser.py ({len(server_assigned)}) ---")
    for mid, code, ename, pname, is_orch in server_assigned:
        orch_note = " [plan-execute-config -> Orchestrator]" if is_orch else ""
        print(f"  {mid:4d} -> {code:32s} | enum={ename} ; profile={pname}{orch_note}")

    # Verify BASE_ALIASES consistency for model_placeholder_m<N> entries
    missing_aliases: list[tuple[int, str, str]] = []
    mismatched_aliases: list[tuple[int, str, str, str]] = []
    for mid, code in sorted(numeric_map.items()):
        if mid < 1000:
            continue
        alias_key = f"model_placeholder_m{mid - 1000}"
        if alias_key not in base_aliases:
            missing_aliases.append((mid, alias_key, code))
        elif base_aliases[alias_key] != code:
            mismatched_aliases.append((mid, alias_key, code, base_aliases[alias_key]))

    alias_only_placeholders: list[tuple[int, str, str]] = []
    for raw_alias, alias_target in sorted(base_aliases.items()):
        m = PLACEHOLDER_ALIAS_RE.match(raw_alias.strip())
        if m:
            mid = 1000 + int(m.group(1))
            if mid not in numeric_map:
                alias_only_placeholders.append((mid, raw_alias, alias_target))

    print("\n--- BASE_ALIASES placeholder consistency ---")
    if not missing_aliases and not mismatched_aliases:
        ge_1000_count = sum(1 for mid in numeric_map if mid >= 1000)
        print(f"  OK: all {ge_1000_count} NUMERIC_MODEL_MAP IDs >= 1000 have matching model_placeholder_m<N> aliases.")
    for mid, alias_key, code in missing_aliases:
        print(f"  MISSING in BASE_ALIASES: {alias_key!r} -> {code!r} (for model_id={mid})")
    for mid, alias_key, code, actual in mismatched_aliases:
        print(f"  MISMATCH in BASE_ALIASES: {alias_key!r} is {actual!r}, expected {code!r} (for model_id={mid})")
    if alias_only_placeholders:
        extras = ", ".join(f"{mid}({alias}->{target})" for mid, alias, target in sorted(alias_only_placeholders))
        print(f"  BASE_ALIASES-only placeholders (not in NUMERIC_MODEL_MAP): {extras}")

    print("\n--- Extra built-in IDs in agy binary not in NUMERIC_MODEL_MAP ---")
    for mid, entry in sorted(builtin.items()):
        if mid in numeric_map:
            continue
        dm = entry.get("defaultmodels")
        gh = entry.get("gemini_helper")
        gm = entry.get("geminimodels_slugs")
        print(f"  {mid:4d} ({entry['enum_name']}) | defaultmodels={dm} helper={gh} geminimodels={gm}")

    print("\n--- Unmapped placeholder IDs in agy embedded JSON models table ---")
    for pname, pdata in sorted(clusters.items()):
        unmapped = [
            m
            for m in pdata["members"]
            if m["model_id"] is not None and m["model_id"] not in numeric_map and m["model_id"] >= 1000
        ]
        if unmapped:
            known_hints = sorted({m["builtin_hint"] for m in pdata["members"] if m["builtin_hint"]})
            is_orch = "plan-execute-config" in pdata["flags"]
            ids_str = ", ".join(f"{m['model_id']}(M{m['model_id'] - 1000})" for m in unmapped)
            print(f"  profile={pname:26s} orch={is_orch!s:5s} hints={known_hints[:3]} -> unmapped: {ids_str}")


def _print_summary(report: dict[str, Any]) -> None:
    """Print a concise human-readable dump of all extracted agy model tables.

    Args:
        report (dict[str, Any]): Output of build_combined_report.
    """
    print(f"Binary: {report['binary_path']}")
    print(f"Protobuf Model enum entries: {report['enum_count']} (max ID: {report['max_enum_id']})")
    print(f"Built-in numeric model entries: {len(report['builtin_models'])}")
    print(f"CodeAssist display-name entries: {len(report['display_names'])}")
    print(f"CLI backend alias entries: {len(report['backend_aliases'])}")
    print(f"Embedded JSON profile clusters: {len(report['profile_clusters'])}\n")

    print("=== Built-in Numeric Model Mappings ===")
    for mid, entry in sorted(report["builtin_models"].items()):
        parts: list[str] = []
        if "defaultmodels" in entry:
            parts.append(f"default={entry['defaultmodels']['slug']!r}")
            if entry["defaultmodels"]["display_name"]:
                parts.append(f"disp={entry['defaultmodels']['display_name']!r}")
        if "gemini_helper" in entry:
            parts.append(f"helper={entry['gemini_helper']['slug']!r}")
        if "geminimodels_slugs" in entry:
            parts.append(f"gemini={entry['geminimodels_slugs']}")
        print(f"  {mid:4d} ({entry['enum_name'] or '?':34s}) -> {' | '.join(parts)}")

    print("\n=== CLI Backend Aliases & Orchestrators ===")
    for slug, pair in sorted(report["backend_aliases"].items()):
        print(f"  {slug:34s} -> {pair[0]!r} ({pair[1]!r})")

    print("\n=== Embedded JSON Profile Clusters (Server-Assigned Placeholder Hints) ===")
    for pname, pdata in sorted(report["profile_clusters"].items()):
        is_orch = "plan-execute-config" in pdata["flags"]
        members_str = ", ".join(f"{m['model_id']}:{m['builtin_hint'] or m['enum_name']}" for m in pdata["members"])
        print(f"  {pname:32s} (orch={is_orch}): {members_str}")


def parse_args(argv: list[str] | None = None) -> Namespace:
    """Parse command-line arguments.

    Args:
        argv (list[str] | None, optional): Argument list override. Defaults to None.

    Returns:
        Namespace: Parsed CLI arguments.
    """
    parser = ArgumentParser(description="Extract AntiGravity model ID-to-name mappings from the agy CLI binary.")
    parser.add_argument(
        "--agy-path",
        type=Path,
        default=None,
        help="Path to the agy binary (defaults to resolving `agy` on PATH).",
    )
    parser.add_argument(
        "--diff-parser",
        nargs="?",
        const=str(DEFAULT_PARSER_PATH),
        default=None,
        help="Compare extracted binary tables against parser.py (optionally pass custom parser.py path).",
    )
    parser.add_argument(
        "--id",
        dest="model_ids",
        type=int,
        action="append",
        default=[],
        help="Inspect specific numeric model ID(s) across all binary sources (repeatable).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit full extracted data as JSON (excluding full 1600+ raw enum_map unless needed).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for agy binary model extraction.

    Args:
        argv (list[str] | None, optional): Argument list override. Defaults to None.

    Returns:
        int: Process exit code.
    """
    args = parse_args(argv)
    if args.agy_path is not None:
        agy_path = args.agy_path.expanduser().resolve()
    else:
        found = shutil.which("agy")
        if not found:
            print("Error: `agy` not found on PATH. Pass --agy-path /path/to/agy.", file=sys.stderr)
            return 1
        agy_path = Path(found).resolve()

    if not agy_path.exists():
        print(f"Error: agy binary not found: {agy_path}", file=sys.stderr)
        return 1

    if args.json and (args.model_ids or args.diff_parser is not None):
        print("Error: --json cannot be combined with --id or --diff-parser.", file=sys.stderr)
        return 2

    if args.diff_parser is not None and not Path(args.diff_parser).exists():
        print(f"Error: parser.py not found: {args.diff_parser}", file=sys.stderr)
        return 1

    binary = AgyBinary(agy_path)
    report = build_combined_report(binary)

    if args.json:
        json_out = {k: v for k, v in report.items() if k != "enum_map"}
        print(json.dumps(json_out, indent=2, sort_keys=True))
        return 0

    if args.model_ids:
        parser_map: dict[int, str] | None = None
        parser_candidate = Path(args.diff_parser) if args.diff_parser else DEFAULT_PARSER_PATH
        if parser_candidate.exists():
            parser_map, _ = load_parser_maps(parser_candidate)
        _print_single_id_lookup(report, args.model_ids, parser_map)
        return 0

    if args.diff_parser is not None:
        _print_diff_parser(report, Path(args.diff_parser))
        return 0

    _print_summary(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
