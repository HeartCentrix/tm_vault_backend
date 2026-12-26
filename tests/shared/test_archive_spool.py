"""Large archive opaque data never needs a whole base64 string in memory."""
import base64
import hashlib
import json
from pathlib import Path
import pytest


def parse(tmp_path, raw, step):
    from shared.archive_spool import ExportSpoolDecoder
    with ExportSpoolDecoder(tmp_path, metadata_limit=1024 * 1024) as parser:
        for offset in range(0, len(raw), step):
            parser.feed(raw[offset:offset + step])
        return parser.finish()


@pytest.mark.parametrize('step', [1, 2, 3, 4, 7, 64, 65536])
def test_every_boundary_and_escaped_base64_preserves_exact_bytes(tmp_path, step):
    payload = bytes(range(256)) * 7
    encoded = base64.b64encode(payload).decode().replace('/', '\\/').replace('+', '\\u002b')
    raw = ('{"value":[{"id":"item", "changeKey":"v1", "data":"' + encoded + '"}]}').encode()
    result = parse(tmp_path, raw, step)
    data = result['value'][0]['data']
    assert Path(data.path).read_bytes() == payload
    assert data.size == len(payload)
    assert data.sha256 == hashlib.sha256(payload).hexdigest()


@pytest.mark.parametrize('raw', [
    b'{"value":[{"data":"YWJj',
    b'{"value":[{"data":"YQ==Yg=="}]}',
    b'{"value":[{"data":"Y!Jj"}]}',
    b'{"value":[{"data":"YQ"}]}',
    b'{"value":[{"data":"YWJj","data":"ZA=="}]}',
    b'{"value":[{"data":"YWJj"}] trailing',
    b'{"value":[{"data":"YWJj\\n"}]}',
])
def test_malformed_export_cannot_publish_a_spooled_receipt(tmp_path, raw):
    from shared.provider_read import ProviderReadError
    with pytest.raises(ProviderReadError):
        parse(tmp_path, raw, 1)


def test_large_data_does_not_use_metadata_budget(tmp_path):
    from shared.archive_spool import ExportSpoolDecoder
    block = b'abc' * 16384
    chunk = base64.b64encode(block)
    expected = hashlib.sha256()
    with ExportSpoolDecoder(tmp_path, metadata_limit=128) as parser:
        parser.feed(b'{"value":[{"id":"x","data":"')
        for _ in range(512):
            parser.feed(chunk)
            expected.update(block)
        parser.feed(b'"}]}')
        result = parser.finish()['value'][0]['data']
        assert result.size == len(block) * 512
        assert result.sha256 == expected.hexdigest()
        assert parser.peak_buffer_bytes < 140000


def test_non_data_metadata_limit_still_applies(tmp_path):
    from shared.provider_read import ProviderReadError
    with pytest.raises(ProviderReadError):
        from shared.archive_spool import ExportSpoolDecoder
        with ExportSpoolDecoder(tmp_path, metadata_limit=128) as parser:
            parser.feed(b'{"message":"' + b'x' * 500 + b'"}')
            parser.finish()


def test_a_whole_answer_is_read_the_same_whatever_way_it_is_cut_into_chunks(tmp_path):
    """Several items, every padding length, both escapes, data before and after its id, an item error, spaces."""
    from shared.archive_spool import ExportSpoolDecoder
    blobs = {f'i{n}': bytes(range(251, 251 - n, -1)) + b'\xff\xfe\xfb' * 3 for n in range(5)}
    def text(blob, n):
        encoded = base64.b64encode(blob).decode()
        return encoded.replace('/', '\\/') if n % 2 else encoded.replace('+', '\\u002B').replace('=', '\\u003d')
    entries = [('{"itemId":"%s","changeKey":"k","data":"%s"}' if n % 2 else '{ "data" : "%s" , "itemId" : "%s"\r\n}')
               % ((i, text(b, n)) if n % 2 else (text(b, n), i)) for n, (i, b) in enumerate(blobs.items())]
    entries.append('{"itemId":"gone","changeKey":null,"error":{"code":"ItemNotFound","message":"\\"data\\":\\"x\\""}}')
    raw = ('{"@odata.context":"https://graph/$metadata#Collection(x)","value":[' + ',\n'.join(entries) + ']}').encode()
    def read(chunks):
        with ExportSpoolDecoder(tmp_path) as parser:
            for chunk in chunks:
                parser.feed(chunk)
            value = parser.finish()['value']
        assert value[-1]['error']['code'] == 'ItemNotFound'
        found = {}
        for entry in value[:-1]:
            path = Path(entry['data'].path)
            found[entry['itemId']] = path.read_bytes()
            path.unlink()
        assert found == blobs
    for step in range(1, 40):
        read([raw[at:at + step] for at in range(0, len(raw), step)])
    for at in range(len(raw) + 1):
        read([raw[:at], raw[at:]])


# Exchange fails while it writes the answer (200 is already sent): its error object stands where the rest of the data was due.
BROKEN_OFF = b'{"value":[{"itemId":"a","data":"YWJj"},{"itemId":"b","data":"QUJDREVG' \
             b'{"error":{"code":"ErrorInternalServerTransientError","message":"secret subject"}}'


@pytest.mark.parametrize('step', [1, 5, 65536])
def test_an_answer_broken_off_by_an_error_says_where_and_why_without_content(tmp_path, step):
    from shared.archive_spool import ExportSpoolDecoder
    from shared.provider_read import ProviderReadError
    with ExportSpoolDecoder(tmp_path) as parser, pytest.raises(ProviderReadError) as raised:
        for at in range(0, len(BROKEN_OFF), step):
            parser.feed(BROKEN_OFF[at:at + step])
    assert raised.value.stage == 'archive_export_invalid_base64'
    where = parser.where()
    assert (where['item'], where['byte']) == (2, '0x7b') and 0 <= where['item_bytes'] <= 6
    if step == 65536:
        assert where['error_code'] == 'ErrorInternalServerTransientError'
    assert 'secret' not in str((where, raised.value))
