"""Only one standalone SUB at physical EOF terminates a text DAT (GH #2053)."""

import codecs
import io

import pandas as pd
import pytest

from lsms_library import local_tools as lt
from tests.test_source_access import _DCT, sources  # noqa: F401 (fixture)


@pytest.mark.parametrize('dictionary', [False, True])
@pytest.mark.parametrize('newline', [b'\n', b'\r\n'])
@pytest.mark.parametrize('blank', [False, True])
def test_dat_end_marker_after_last_pair(sources, dictionary, newline, blank):
    # As in the release, preserve every pair, including the one before a blank.
    name = '2019/Data/Pairs.DAT'
    rows = b'CLUST,POPUL\n1,20\n2,30\n' + b'\n' * blank
    raw = rows.replace(b'\n', newline) + b'\x1a'
    # This fixture uses the legacy DVC digest, which normalizes CRLF to LF.
    digest = sources.sidecar(name, rows + b'\x1a')
    blob = sources.cache / digest[:2] / digest[2:]
    blob.write_bytes(raw)
    if dictionary:
        sources.sidecar('2019/Data/Pairs.DCT', _DCT)

    expected = pd.DataFrame({'CLUST': [1, 2], 'POPUL': [20, 30]})
    api = sources.country['2019'].sources
    pd.testing.assert_frame_equal(api.read('pairs.dat'), expected)
    pd.testing.assert_frame_equal(lt.get_dataframe(sources.root / name), expected)
    assert blob.read_bytes() == raw

    # Even the omitted byte must be present at checksum verification.
    blob.write_bytes(raw[:-1])
    with pytest.raises(ValueError, match='DVC checksum mismatch'):
        api.read('pairs.dat')


@pytest.mark.parametrize('dictionary', [False, True])
@pytest.mark.parametrize('records', [
    b'1,20\n2,30',                  # real last record, no newline
    b'1,20\n2,30\n',                # ordinary newline
    b'1,20\n\x1a\n2,30',            # interior record
    b'1,20\n2,30\x1a',              # embedded at EOF
    b'1,20\n2,\x1a',                # complete field
    b'1,20\n2,"\x1a"',              # quoted field
    b'1,"a\n\x1a\nb"\n2,30',        # standalone within a quoted field
    b'1,"a\x1ab"\n2,30\n\x1a',      # earlier marker plus terminal one
    b'1,20\n\x1a\x1a',              # consecutive bytes
    b'1,20\n\x1a\r\n\x1a',          # consecutive records
    b'1,20\n \x1a',                 # leading space
    b'1,20\n\x1a ',                 # trailing space
    b'1,20\n\x1a\n',                # not at physical EOF
])
def test_other_dat_records_are_unchanged(tmp_path, dictionary, records):
    raw = b'CLUST,POPUL\n' + records
    path = tmp_path / 'pairs.dat'
    path.write_bytes(raw)
    if dictionary:
        path.with_suffix('.dct').write_bytes(_DCT)
    # The same bytes as CSV exercise the unchanged text reader.
    control = tmp_path / 'pairs.csv'
    control.write_bytes(raw)
    pd.testing.assert_frame_equal(lt.get_dataframe(path), lt.get_dataframe(control))
    assert path.read_bytes() == raw


@pytest.mark.parametrize('raw', [
    b'\x1a', b'\r\n\x1a',                 # no preceding record
    b'CLUST,POPUL\n1,"unfinished\n\x1a',  # CSV fails, fallback sees original bytes
])
def test_unrecognized_input_keeps_legacy_fallback(tmp_path, raw):
    dat, csv = tmp_path / 'raw.dat', tmp_path / 'raw.csv'
    dat.write_bytes(raw)
    csv.write_bytes(raw)
    pd.testing.assert_frame_equal(lt.get_dataframe(dat), lt.get_dataframe(csv))


@pytest.mark.parametrize('encoding', [None, 'UTF8', 'utf-8-sig'])
def test_utf8_signature_alone_is_no_record(tmp_path, encoding):
    dat, csv = tmp_path / 'blank.dat', tmp_path / 'blank.csv'
    raw = codecs.BOM_UTF8 + b' \r\n\t\r\n\x1a'
    dat.write_bytes(raw)
    csv.write_bytes(raw)
    pd.testing.assert_frame_equal(
        lt.get_dataframe(dat, encoding=encoding), lt.get_dataframe(csv, encoding=encoding))
    assert dat.read_bytes() == raw


def test_signature_bytes_are_preserved_when_records_exist():
    raw = codecs.BOM_UTF8 + b'CLUST,POPUL\r\n1,20\r\n\x1a'
    assert lt._dat_record_bytes(raw, 'utf-8-sig') == raw[:-1]
    # Under Latin-1 those three bytes are themselves a field.
    raw = codecs.BOM_UTF8 + b'\r\n\x1a'
    assert lt._dat_record_bytes(raw, 'latin-1') == raw[:-1]


def test_dat_end_probe_rewinds_when_end_seek_is_unimplemented():
    class RewindOnly(io.BytesIO):
        def seek(self, offset, whence=io.SEEK_SET):
            if whence == io.SEEK_END:
                raise NotImplementedError
            return super().seek(offset, whence)

    raw = b'CLUST,POPUL\n1,20\n'
    stream = RewindOnly(raw)
    stream.read(5)
    assert lt._dat_csv_input(stream, None) is stream
    assert stream.read() == raw


@pytest.mark.parametrize('records', [
    b'12345,20\n23456,.\n',           # headerless CSV, comma in the DCT gap
    b'12345    20\n23456     .\n',     # genuine fixed width
])
def test_dos_marker_is_absent_from_dictionary_layout_sample(tmp_path, records):
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT)
    path.write_bytes(records + b'\x1a')
    frame = lt.get_dataframe(path)
    assert frame['CLUST'].tolist() == [12345, 23456]
    assert frame['POPUL'].iloc[0] == 20
    assert pd.isna(frame['POPUL'].iloc[1])


@pytest.mark.parametrize('dictionary', [False, True])
@pytest.mark.parametrize('encoding, value, ending', [
    ('latin-1', 'café', b'\r\x1a'),
    ('utf-8', 'café', b'\n\x1a'),
    ('utf-16-le', '\u1a0a', b''),  # same last two bytes, one real character
])
def test_dat_eof_preserves_encoded_fields(tmp_path, dictionary, encoding, value, ending):
    path = tmp_path / 'pairs.dat'
    if dictionary:
        path.with_suffix('.dct').write_bytes(_DCT)
    raw = f'CLUST,POPUL\n1,{value}'.encode(encoding) + ending
    assert raw.endswith((b'\r\x1a', b'\n\x1a'))
    path.write_bytes(raw)
    assert lt.get_dataframe(path, encoding=encoding)['POPUL'].tolist() == [value]


def test_marker_is_not_a_general_text_rule(tmp_path):
    path = tmp_path / 'pairs.csv'
    path.write_bytes(b'CLUST,POPUL\n1,20\n\x1a')
    assert lt.get_dataframe(path)['CLUST'].tolist() == ['1', '\x1a']


@pytest.mark.parametrize('signature, header, encoding', [
    (True, b'CLUST,POPUL', None),
    (True, b'CLUST,POPUL', 'utf8'),
    (True, b'CLUST,POPUL', 'utf-8-sig'),
    (True, b'"CLUST","POPUL"', None),
    (False, b'"CLUST","POPUL"', None),
    (False, b'"CLUST",POPUL', None),
    (False, b'CLUST,"POPUL"', None),
])
@pytest.mark.parametrize('size', [1, 52])
def test_marked_dictionary_header_is_never_an_observation(
        tmp_path, signature, header, encoding, size):
    # Removing SUB can newly admit a short file as headerless. An unmarked
    # control can have the same false first observation, so check every value.
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT)
    raw = (codecs.BOM_UTF8 if signature else b'') + header + b'\r\n'
    raw += b'1,20\r\n' * size + b'\x1a'
    path.write_bytes(raw)
    expected = pd.DataFrame({'CLUST': [1] * size, 'POPUL': [20] * size})
    pd.testing.assert_frame_equal(lt.get_dataframe(path, encoding=encoding), expected)
    assert path.read_bytes() == raw


@pytest.mark.parametrize('header', [
    b'"CLUST","OTHER"',              # partial name match
    b'"POPUL","CLUST"',              # right names in reverse
    b'"CLUST","CLUST"',              # duplicate
    b'"CLUST","POPUL","EXTRA"',      # extra field
    b'"CLUST", POPUL',                # leading space in field
    b'"CLUST ","POPUL"',             # trailing space inside quotes
    b'"CLUST" ,"POPUL"',             # text after closing quote
    b'"CLU\nST","POPUL"',            # name spans physical lines
    b'"CLUST","POPUL',               # unterminated
    codecs.BOM_UTF8 + b'CLUST,OTHER',
    b'CLUST,OTHER',
    b'CLUST, POPUL',                  # spaces are significant in CSV
    b' CLUST,POPUL ',
    b'\n' + codecs.BOM_UTF8 + b'CLUST,POPUL',  # interior FEFF is data
    codecs.BOM_UTF8 * 2 + b'CLUST,POPUL',
])
def test_marker_does_not_authorize_an_ambiguous_dictionary_header(tmp_path, header):
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT)
    path.write_bytes(header + b'\n1,20\n\x1a')
    with pytest.raises(lt.DatLayoutError):
        lt.get_dataframe(path)


def test_marked_dictionary_names_must_be_distinct_under_case_matching(tmp_path):
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT.replace(b'POPUL', b'clust'))
    path.write_bytes(b'CLUST,CLUST\n1,20\n\x1a')
    with pytest.raises(lt.DatLayoutError):
        lt.get_dataframe(path)


@pytest.mark.parametrize('header', [
    b'"CLUST","POPUL"', codecs.BOM_UTF8 + b'CLUST,POPUL', b'CLUST,POPUL',
])
@pytest.mark.parametrize('payload', [
    b'41,42,43',                 # pandas can silently turn 41 into the index
    b'41,42,43,44\n45,46,47,48',
    b'41',                       # missing field, no delimiter
    b'""',                       # quoted empty value is not a blank line
    b'41,"42,43",44',            # quoted comma is part of the second field
    b'41,42\n' * 51 + b'43,44,45',
    b'41,42\n' * 51 + b'43',
    b'41,"42\n43',               # final marker cannot complete a quoted field
])
def test_marker_cannot_shift_or_pad_dictionary_fields(tmp_path, header, payload):
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT)
    path.write_bytes(header + b'\n' + payload + b'\n\x1a')
    with pytest.raises(lt.DatLayoutError):
        lt.get_dataframe(path)


def test_marker_preserves_explicit_blank_fields_and_blank_lines(tmp_path):
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT)
    path.write_bytes(b'\r\n"CLUST","POPUL"\r\n \t\r\n41,\r\n,43\r\n\x1a')
    expected = pd.DataFrame({'CLUST': [41.0, None], 'POPUL': [None, 43.0]})
    pd.testing.assert_frame_equal(lt.get_dataframe(path), expected)


def test_marked_dictionary_preserves_quoted_fields(sources):
    raw = (codecs.BOM_UTF8 + b'"clust","popul"\n'
           b'1,"several, words"\n2,"first\nsecond"\n3,"a ""quote"""\n\x1a')
    sources.sidecar('2019/Data/Pairs.DAT', raw)
    sources.sidecar('2019/Data/Pairs.DCT', _DCT)
    expected = pd.DataFrame({'clust': [1, 2, 3],
                             'popul': ['several, words', 'first\nsecond', 'a "quote"']})
    pd.testing.assert_frame_equal(sources.country['2019'].sources.read('Pairs.DAT'), expected)
    pd.testing.assert_frame_equal(lt.get_dataframe(sources.root / '2019/Data/Pairs.DAT'), expected)


@pytest.mark.parametrize('encoding', [None, 'UTF8', 'utf-8-sig'])
def test_marked_signature_before_blank_line(tmp_path, encoding):
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT)
    path.write_bytes(codecs.BOM_UTF8 + b'\nCLUST,POPUL\n1,20\n\x1a')
    expected = pd.DataFrame({'CLUST': [1], 'POPUL': [20]})
    pd.testing.assert_frame_equal(lt.get_dataframe(path, encoding=encoding), expected)


def test_marked_latin1_signature_bytes_can_be_part_of_a_record(tmp_path):
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT)
    path.write_bytes(codecs.BOM_UTF8 + b'1,20\n2,30\n\x1a')
    expected = pd.DataFrame({'CLUST': [codecs.BOM_UTF8.decode('latin-1') + '1', '2'],
                             'POPUL': [20, 30]})
    pd.testing.assert_frame_equal(lt.get_dataframe(path, encoding='latin-1'), expected)


def test_unmarked_dictionary_uses_the_original_layout_sample(tmp_path, monkeypatch):
    # Coverage for the call shared with the sentinel audit. No EOF rule
    # is activated by an earlier SUB, a quoted field or a signature alone.
    original = lt._detect_dat_layout
    seen = []

    def record(lines, names, specs, **kwargs):
        seen.append((lines[0], kwargs.get('dos_eof', False)))
        return original(lines, names, specs, **kwargs)

    monkeypatch.setattr(lt, '_detect_dat_layout', record)
    path = tmp_path / 'pairs.DAT'
    path.with_suffix('.DCT').write_bytes(_DCT)
    for first in ('CLUST,POPUL', '"CLUST","POPUL"', '\ufeffCLUST,POPUL'):
        path.write_bytes((first + '\n1,20\n2,"a\x1ab"\n').encode())
        lt.get_dataframe(path)
        assert seen[-1] == (first, False)
