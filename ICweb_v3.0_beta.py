"""IC-7300 web kontrola: CI-V preko USB serijskog porta + web sucelje (aiohttp/WebSocket).
+ waterfall (scope) i audio RX u browseru.
+ DODANO: filteri FIL1/2/3, 8 CW makronaredbi, prekid CW predaje, direktni unos CW teksta.
  Web sucelje za nove funkcije je na adresi  /cw  (index.html ostaje netaknut).

Pokretanje:  python server.py --port COM3 --password tvojalozinka --audio-out "USB Audio CODEC"
Potrebno:    pip install pyserial aiohttp numpy sounddevice

WebSocket protokol (binarne poruke, prvi bajt = tip):
  0x01 + 8 bajtova (2x uint32 BE: f_low, f_high u Hz) + N bajtova piksela (0-160)  -> waterfall red
  0x02 + N bajtova u-law audio (8 kHz, mono)                                       -> zvuk u browseru
  0x03 + N bajtova u-law audio (klijent -> radio, samo dok je PTT aktivan)         -> TX

Nove WS naredbe (tekst JSON {"k":..., "v":...}):
  {"k":"filter","v":1|2|3}   postavi FIL1/2/3 za trenutni mod (06h + filter bajt)
  {"k":"cw","v":"<tekst>"}   predaja CW teksta (17h, do 30 znakova po okviru);
                             ako nije CW mod, automatski prebaci na CW
  {"k":"cw_stop"}            prekini CW makro predaju (17h 00h) + vrati u RX (1Ch 00h 00h)
Makronaredbe: GET/POST /api/macros (sprema se u ic7300_macros.json pored skripte)
"""
import argparse, asyncio, base64, json, threading, time
import concurrent.futures, wave, queue
import datetime
from pathlib import Path
from serial.tools import list_ports
import serial, struct, ssl, re, os, tempfile, shutil, secrets, hmac, subprocess
from aiohttp import web
try:
    import numpy as np
    import sounddevice as sd
except ImportError:          # audio je opcionalan
    np = sd = None

VERSION = 'v2.6 beta25 (COM port settings)'

CTRL = 0xE0
MODES = {0: 'LSB', 1: 'USB', 2: 'AM', 3: 'CW', 4: 'RTTY', 5: 'FM', 7: 'CW-R', 8: 'RTTY-R'}
MODE_ID = {v: k for k, v in MODES.items()}
LEVELS = {'af': 0x01, 'rf': 0x02, 'sql': 0x03, 'power': 0x0A, 'cwspd': 0x0C}   # cmd 14 xx
FLAGS = {'nb': 0x22, 'nr': 0x40, 'anf': 0x41}                    # cmd 16 xx, 0/1
SWR_LIMIT = 1.4  # Omjer 1.4:1; CI-V skala je priblizna, provjeriti na IC-7300.
METERS = {0x02: 'smeter', 0x11: 'pwr_meter', 0x12: 'swr', 0x13: 'alc_meter'}        # cmd 15 xx

# Poseban kljuc za gasenje PC-a. Nije dostupan preko web servera.
SHUTDOWN_KEY_PATH = Path(__file__).with_name('icweb_shutdown_key.txt')

def load_shutdown_key():
    if SHUTDOWN_KEY_PATH.exists():
        key = SHUTDOWN_KEY_PATH.read_text(encoding='utf-8').strip()
        if len(key) < 5:
            raise RuntimeError('icweb_shutdown_key.txt mora sadrzavati kljuc od barem 5 znakova')
        return key
    key = secrets.token_urlsafe(4)
    # Ekskluzivno kreiranje: nikad ne pregazi postojeci kljuc.
    try:
        with SHUTDOWN_KEY_PATH.open('x', encoding='utf-8') as f:
            f.write(key + '\n')
    except FileExistsError:
        return load_shutdown_key()
    print('[ICWEB] Kljuc za SHUTDOWN PC spremljen u:', SHUTDOWN_KEY_PATH)
    return key

MACRO_PATH = Path(__file__).with_name('ic7300_macros.json')
ADIF_PATH = Path(__file__).with_name('ic7300_log.adi')

# Donje granice radioamaterskih bandova (ne frekvencije za SSB/FT8).
# Posebno važno: FT4 na 7.0475 MHz i FT8 na 7.074 MHz pripadaju 40M.
BANDS = [(1800000, '160M'), (3500000, '80M'), (5300000, '60M'), (7000000, '40M'),
         (10100000, '30M'), (14000000, '20M'), (18068000, '17M'), (21000000, '15M'),
         (24890000, '12M'), (28000000, '10M'), (50000000, '6M'), (70000000, '4M'), (144000000, '2M'), (430000000, '70CM')]


def adif_band(freq):
    for f, b in reversed(BANDS):
        if freq >= f:
            return b
    return ''


def adif_record(call, rst, rstr, freq, mode, mycall='', grid='', name='', qth='', dxgrid=''):
    now = datetime.datetime.now(datetime.timezone.utc)
    fields = [('call', call), ('mode', mode),
              ('rst_sent', rst), ('rst_rcvd', rstr), ('name', name), ('qth', qth),
              ('qso_date', now.strftime('%Y%m%d')), ('time_on', now.strftime('%H%M%S')),
              ('band', adif_band(freq).lower()), ('freq', '%.6f' % (freq / 1e6)),
              ('station_callsign', mycall), ('my_gridsquare', grid), ('gridsquare', dxgrid)]
    return ''.join('<%s:%d>%s ' % (k.upper(), len(v.encode('utf-8')), v) for k, v in fields if v) + '<EOR>\n'


def adif_append(call, rst, rstr, freq, mode, mycall='', grid='', name='', qth='', dxgrid=''):
    with ADIF_LOCK:
        return _adif_append_unlocked(call, rst, rstr, freq, mode, mycall, grid, name, qth, dxgrid)

def _adif_append_unlocked(call, rst, rstr, freq, mode, mycall='', grid='', name='', qth='', dxgrid=''):
    """Dopise QSO u ADIF log; vraca ukupan broj zapisa."""
    rec = adif_record(call, rst, rstr, freq, mode, mycall, grid, name, qth, dxgrid)
    fresh = not ADIF_PATH.exists()
    with open(ADIF_PATH, 'a', encoding='utf-8') as f:
        if fresh:
            f.write('ADIF export from IC-7300 Web Remote\n'
                    '<ADIF_VER:5>3.1.4\n<PROGRAMID:10>IC7300WEB\n<EOH>\n\n')
        f.write(rec)
    n = 0
    try:
        n = sum(1 for line in open(ADIF_PATH, encoding='utf-8') if '<eor>' in line.lower())
    except Exception:
        pass
    return n


# ADIF parser radi s bajtovima: ADIF duljine su UTF-8 bajtovi, ne znakovi.
ADIF_LOCK = threading.RLock()
EDIT_FIELDS = ('CALL','RST_SENT','RST_RCVD','NAME','QTH','QSO_DATE','TIME_ON','FREQ','BAND','MODE')

def adif_parse(raw):
    tags = []
    pos = 0
    pattern = re.compile(rb'<([A-Za-z_][A-Za-z_0-9]*)(?::([0-9]+)(?::[^>]*)?)?>', re.I)
    while pos < len(raw):
        m = pattern.search(raw, pos)
        if not m:
            break
        tag = m.group(1).decode('ascii').upper()
        if tag in ('EOR','EOH'):
            tags.append((tag, b''))
            pos = m.end()
            continue
        if m.group(2) is None:
            pos = m.end()
            continue
        size = int(m.group(2))
        if size > 1000000 or m.end()+size > len(raw):
            raise ValueError('Neispravna ADIF duljina polja')
        tags.append((tag, raw[m.end():m.end()+size]))
        pos = m.end()+size
    return tags

def adif_load():
    if not ADIF_PATH.exists():
        return [], []
    raw = ADIF_PATH.read_bytes()
    if not raw.strip():
        return [], []
    header, records, current = [], [], []
    for tag, value in adif_parse(raw):
        if tag == 'EOH':
            header = current
            current = []
        elif tag == 'EOR':
            records.append(current)
            current = []
        else:
            current.append((tag, value))
    if current:
        raise ValueError('ADIF sadrži nedovršen zapis')
    return header, records

def adif_field(record, tag):
    return next((v.decode('utf-8', 'replace') for k,v in record if k == tag), '')

def adif_serialize(header, records):
    def encode_fields(fields):
        return b' '.join(b'<'+k.encode('ascii')+b':'+str(len(v)).encode('ascii')+b'>'+v for k,v in fields)
    if header:
        out = b'ADIF export from IC-7300 Web Remote\n'+encode_fields(header)+b'\n<EOH>\n\n'
    else:
        out = b'ADIF export from IC-7300 Web Remote\n<ADIF_VER:5>3.1.4\n<PROGRAMID:10>IC7300WEB\n<EOH>\n\n'
    for rec in records:
        out += encode_fields(rec)+b' <EOR>\n'
    return out

def adif_update(index, changes):
    with ADIF_LOCK:
        header, records = adif_load()
        if not (0 <= index < len(records)):
            raise ValueError('Veza nije pronađena')
        rec = records[index]
        for tag, value in changes.items():
            if tag not in EDIT_FIELDS:
                continue
            val = str(value).strip()
            if tag == 'CALL':
                val = val.upper()
                if not val or len(val) > 10:
                    raise ValueError('Callsign mora imati 1–10 znakova')
            if tag in ('RST_SENT','RST_RCVD') and len(val) > 3:
                raise ValueError('RST ima najviše 3 znaka')
            if tag == 'NAME' and len(val) > 10 or tag == 'QTH' and len(val) > 15:
                raise ValueError('Predugačko polje Name/QTH')
            if tag == 'QSO_DATE' and not re.fullmatch(r'\d{8}', val):
                raise ValueError('Date must be YYYYMMDD')
            if tag == 'TIME_ON' and not re.fullmatch(r'\d{4}(?:\d{2})?', val):
                raise ValueError('Vrijeme mora biti HHMM ili HHMMSS')
            if tag == 'FREQ':
                try:
                    if not (0 < float(val) < 1000): raise ValueError()
                except ValueError: raise ValueError('Frekvencija mora biti u MHz')
            rec = [(k,v) for k,v in rec if k != tag]
            if val:
                rec.append((tag, val.encode('utf-8')))
        records[index] = rec
        # Sačuvaj originalni log prije zamjene, a novu verziju zapiši atomarno.
        tmp = None
        try:
            with tempfile.NamedTemporaryFile(dir=str(ADIF_PATH.parent), delete=False) as f:
                tmp = Path(f.name)
                f.write(adif_serialize(header, records))
                f.flush()
                os.fsync(f.fileno())
            shutil.copy2(ADIF_PATH, ADIF_PATH.with_suffix('.adi.bak'))
            os.replace(tmp, ADIF_PATH)
        finally:
            if tmp and tmp.exists(): tmp.unlink()


def adif_delete(index):
    """Obriši jedan QSO uz backup i atomarnu zamjenu ADIF datoteke."""
    with ADIF_LOCK:
        header, records = adif_load()
        if not (0 <= index < len(records)):
            raise ValueError('Veza nije pronađena')
        del records[index]
        tmp = None
        try:
            with tempfile.NamedTemporaryFile(dir=str(ADIF_PATH.parent), delete=False) as f:
                tmp = Path(f.name)
                f.write(adif_serialize(header, records))
                f.flush()
                os.fsync(f.fileno())
            shutil.copy2(ADIF_PATH, ADIF_PATH.with_suffix('.adi.bak'))
            os.replace(tmp, ADIF_PATH)
        finally:
            if tmp and tmp.exists():
                tmp.unlink()


def norm8(m, limit=1000, count=15):
    """Normaliziraj listu na tocno count stringova (makro M1..)."""
    m = [str(x)[:limit] for x in m][:count]
    return m + [''] * (count - len(m))


def norm_names(n, count=15):
    """Imena makroa: do 8 znakova; po defaultu M1..M(count)."""
    n = [str(x)[:8] for x in n][:count]
    return n + ['M%d' % (i + 1) for i in range(len(n), count)]


def load_macros():
    """Vraca (tekstovi, imena) - staru datoteku prihvaca."""
    try:
        d = json.loads(MACRO_PATH.read_text(encoding='utf-8'))
        return norm8(d.get('macros', []), count=15), \
            norm_names(d.get('names', []), count=15), \
            str(d.get('mycall', ''))[:12], str(d.get('gridsquare', ''))[:8]
    except Exception:
        return [''] * 15, norm_names([], count=15), '', ''


def save_macros(m, n=None, mycall='', grid=''):
    """Atomski spremi svih 15 CW makroa; greške se prosljeđuju API-ju."""
    data = {'macros': norm8(m, count=15),
            'names': norm_names(n or [], count=15),
            'mycall': str(mycall)[:12], 'gridsquare': str(grid)[:8]}
    temp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                                         dir=MACRO_PATH.parent, prefix='.cw_macros_',
                                         suffix='.tmp', delete=False) as f:
            temp = Path(f.name)
            json.dump(data, f, ensure_ascii=False, indent=1)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, MACRO_PATH)
    finally:
        if temp is not None and temp.exists():
            temp.unlink()
    return data


def bcd_freq(f):
    s = f"{int(f):010d}"
    return bytes(int(s[i:i + 2], 16) for i in (8, 6, 4, 2, 0))


def parse_freq(b):
    return int(''.join(f"{x:02X}" for x in reversed(b)))


def bcd_lvl(v):
    s = f"{max(0, min(255, int(v))):04d}"
    return bytes([int(s[:2], 16), int(s[2:], 16)])


def parse_lvl(b):
    return int(f"{b[0]:02X}{b[1]:02X}")


class Radio:
    MORSE = {'A': '.-', 'B': '-...', 'C': '-.-.', 'D': '-..', 'E': '.', 'F': '..-.',
             'G': '--.', 'H': '....', 'I': '..', 'J': '.---', 'K': '-.-', 'L': '.-..',
             'M': '--', 'N': '-.', 'O': '---', 'P': '.--.', 'Q': '--.-', 'R': '.-.',
             'S': '...', 'T': '-', 'U': '..-', 'V': '...-', 'W': '.--', 'X': '-..-',
             'Y': '-.--', 'Z': '--..', '0': '-----', '1': '.----', '2': '..---',
             '3': '...--', '4': '....-', '5': '.....', '6': '-....', '7': '--...',
             '8': '---..', '9': '----.', '.': '.-.-.-', ',': '--..--', '?': '..--..',
             '/': '-..-.', '=': '-...-', '+': '.-.'}

    def __init__(self, port, baud, addr, keyline='RTS'):
        self.closed = False
        self.port = port
        self.baud = baud
        self.addr = addr
        # Na IC-7300u se preko DTR/RTS moze raditi USB SEND / USB Keying(CW).
        # Ako su linije aktivne pri otvaranju, u CW modu radio odmah prelazi u TX.
        self.ser = None
        self._open_port()
        self.key_line = keyline        # 'RTS' ili 'DTR' - mora odgovarati postavci
                                       # USB Keying (CW) u radiju
        self._key_down = False
        self.cw_mode = 'buf'           # CI-V 17h, bez potrebe za RTS
        self.state = {}
        self.lock = threading.Lock()
        self.on_change = lambda d: None
        self.on_cw_key = lambda down: None
        self.on_scope = lambda b: None
        self.sc = None
        self.scbuf = bytearray()
        self._reading_b = False     # sljedeci direktni 03 odgovor = TX (sub VFO B)
        self._direct = False        # je li okvir direktan odgovor (E0) ili broadcast (00)
        self._want_txfreq = False   # treba procitati TX (sub VFO B) - samo na dogadjaj
        self._cw_cancel = False     # prekid CW predaje (makro/direktni tekst)
        self._cw_wait_ack = False   # cekamo FB/NG potvrdu za 17h komad
        self._cw_ack = None         # 'ok' / 'ng' zadnja potvrda
        self._last_scope = 0.0      # vrijeme zadnjeg scope (27 00) okvira
        self.swr_fault = None
        self.swr_high_count = 0
        self._last_pwr_at = 0.0
        self._last_pwr_raw = 0
        self._last_rf_positive_at = 0.0  # vrijeme zadnje potvrdene RF snage
        self._swr_tx_seen = False
        self._swr_last_log = 0.0
        self._cw_running = False
        self._cw_generation = 0  # ponistava prethodne CW makro niti
        self.on_swr_trip = lambda ratio: None
        self.callsign = ''          # pozivni znak za zamjenu (call) u makroima

    def _open_port(self):
        """Otvori serijski port (tolerira ako radio nije spreman) i odmah
        ugasi DTR/RTS (sprijecava trenutni TX pri bootu zbog USB Keyinga)."""
        try:
            self.ser = serial.Serial(self.port, self.baud, timeout=0.1)
        except Exception:
            self.ser = None
            return False
        try:
            self.ser.setDTR(False)
            self.ser.setRTS(False)
        except Exception:
            pass
        return True

    def _drop_port(self):
        try:
            if self.ser:
                self.ser.close()
        except Exception:
            pass
        self.ser = None

    def send(self, cmd, data=b''):
        if self.closed or not self.ser:
            return
        with self.lock:
            try:
                self.ser.write(bytes([0xFE, 0xFE, self.addr, CTRL]) + cmd + data + b'\xFD')
            except Exception:
                self._drop_port()

    def set(self, k, v):
        if self.state.get(k) != v:
            self.state[k] = v
            self.on_change({k: v})

    def key(self, down):
        """Spusta/podize key liniju (USB Keying CW)."""
        down = bool(down)
        if down and self.swr_fault is not None:
            return  # SWR lockout: no new CW key-down
        if down == self._key_down:
            return
        self._key_down = down
        if not self.ser:
            return
        if self.key_line == 'DTR':
            self.ser.setDTR(down)
        else:
            self.ser.setRTS(down)
        self.on_cw_key(down)

    def _precise_sleep(self, t):
        """Kratko spavanje s ms preciznoscu (hybrid: sleep + busy-wait)."""
        if t <= 0:
            return
        if t > 0.01:
            time.sleep(t - 0.004)
        end = time.perf_counter() + min(t, 0.01)
        while time.perf_counter() < end:
            pass

    def cw_key_send(self, text):
        """Predaja CW titranjem key linije (USB Keying CW) - bez buffera,
        prekidivo u bilo kojem trenutku, ravnomjerno na svim brzinama.
        U radiju: USB SEND = OFF, USB Keying (CW) = linija kao --keyline."""
        text = str(text).replace('(call)', self.callsign or '')
        data = ''.join(ch for ch in text.upper()
                       if ch in self.MORSE or ch == ' ')
        if not data.strip() or self.swr_fault is not None:
            return
        self._cw_cancel = False
        self._cw_generation += 1
        generation = self._cw_generation

        def worker():
            self._cw_running = True
            try:
                if self.state.get('mode') not in ('CW', 'CW-R'):
                    self.send(b'\x06', bytes([MODE_ID['CW'], self.state.get('filt', 1)]))
                    self.set('mode', 'CW')
                    time.sleep(0.1)
                word_gap = False
                for ch in data:
                    if self._cw_cancel or self.swr_fault is not None or generation != self._cw_generation:
                        break
                    if ch == ' ':
                        word_gap = True
                        continue
                    if word_gap:
                        u = 1.2 / max(5, self.state.get('cwspd') or 20)
                        self._precise_sleep(4 * u)     # dovrsetak word gapa (7u)
                        word_gap = False
                        if self._cw_cancel or self.swr_fault is not None or generation != self._cw_generation:
                            break
                    u = 1.2 / max(5, self.state.get('cwspd') or 20)
                    for i, el in enumerate(self.MORSE[ch]):
                        if self._cw_cancel or self.swr_fault is not None or generation != self._cw_generation:
                            break
                        self.key(True)
                        self._precise_sleep(u if el == '.' else 3 * u)
                        self.key(False)
                        if i < len(self.MORSE[ch]) - 1:
                            self._precise_sleep(u)     # unutar znaka
                    if self._cw_cancel or self.swr_fault is not None or generation != self._cw_generation:
                        break
                    self._precise_sleep(2 * u)         # razmak izmedu znakova
            finally:
                if generation == self._cw_generation:
                    self.key(False)
                    self._cw_running = False

        threading.Thread(target=worker, daemon=True).start()

    def cw_send(self, text):
        """Predaja CW teksta (17h, do 30 znakova po okviru). Ako nije CW mod,
        prebaci na CW (uz BK-IN u radiju radio odmah predaje). Buffer radija prima
        ogranicen broj znakova (~60), pa se svaki komad POTVRDUJE: NG odgovor =
        pun buffer -> komad se ponavlja nakon pauze. Prije sljedeceg komada ceka
        ~90% njegovog trajanja (racunato po brzini kljuca i razmacima), tako da
        buffer drži malo zalihe i u eteru NEMA pauza.
        Radi u pozadinskoj niti."""
        if self.cw_mode == 'key':
            self.cw_key_send(text)
            return
        text = str(text).replace('(call)', self.callsign or '')
        data = bytes(ord(ch) for ch in text if 0x20 <= ord(ch) <= 0x7E)
        if not data or self.swr_fault is not None:
            return
        self._cw_cancel = False
        self._cw_generation += 1
        generation = self._cw_generation

        def worker():
            self._cw_running = True
            try:
                self._cw_buffer_worker(data, generation)
            finally:
                if generation == self._cw_generation:
                    self._cw_running = False

        threading.Thread(target=worker, daemon=True).start()

    def _cw_buffer_worker(self, data, generation):
            if self.state.get('mode') not in ('CW', 'CW-R'):
                self.send(b'\x06', bytes([MODE_ID['CW'], self.state.get('filt', 1)]))
                self.set('mode', 'CW')
                time.sleep(0.1)
            wpm = self.state.get('cwspd') or 20
            for i in range(0, len(data), 30):
                if self._cw_cancel or self.swr_fault is not None or generation != self._cw_generation:
                    break
                chunk = data[i:i + 30]
                while not self._cw_cancel and self.swr_fault is None and generation == self._cw_generation:          # dok radio ne potvrdi (FB)
                    self._cw_ack = None
                    self._cw_wait_ack = True
                    self.send(b'\x17', chunk)
                    t0 = time.time()
                    while self._cw_ack is None and time.time() - t0 < 2.0 and not self._cw_cancel and self.swr_fault is None and generation == self._cw_generation:
                        time.sleep(0.02)
                    if self._cw_ack != 'ng':
                        break                       # 'ok' (ili nema odgovora) -> dalje
                    if self._cw_cancel or self.swr_fault is not None or generation != self._cw_generation:
                        break
                    time.sleep(1.5)                 # pun buffer: pricekaj pa ponovi
                if self._cw_cancel or self.swr_fault is not None or generation != self._cw_generation:
                    break
                # Sljedeci komad saljemo kad je ~polovica prethodnog odigrana
                # (50% procjene: 6 jedinica/znak + 4/razmak). Buffer drži zalihu,
                # pa nikad ne prazni -> nema pauza ni ispadanja BKIN-a. Ako bi
                # pretjerali, radio odgovori NG i komad se ponovi (bez gubitka).
                wait_s = (6 * len(chunk) + 4 * chunk.count(b' ')) * 1.2 / max(5, wpm) * 0.5
                end_wait = time.monotonic() + wait_s
                while time.monotonic() < end_wait and not self._cw_cancel and self.swr_fault is None and generation == self._cw_generation:
                    time.sleep(min(0.03, max(0, end_wait - time.monotonic())))

    def cw_stop(self):
        """Prekini CW predaju odmah: pusti key liniju, zaustavi nit, isprazni
        CW buffer radija (17h 00h) i vrati u RX (1Ch 00h 00h)."""
        self._cw_cancel = True
        self._cw_generation += 1
        try:
            self.key(False)
        except Exception:
            pass
        # 17 FF = zaustavlja slanje CW poruke (sluzbeni Icom kod! 17 00 ne radi)
        self.send(b'\x17', b'\xFF')
        self.send(b'\x1C\x00', b'\x00')   # odmah u RX
        self.set('ptt', 0)

    def reader(self):
        buf = bytearray()
        while not self.closed:
            try:
                if not self.ser:
                    # radio nedostupan (ugasen/resetiran) - pokusaj ponovno
                    if self._open_port():
                        print('** Serijski port otvoren:', self.port, '- ponovno očitavanje')
                        self.scope_init()
                        self.read_initial_state()
                    else:
                        print('!! Nema veze s radio-stanicom na', self.port,
                              '- pokusavam svake 2 s')
                    time.sleep(2.0)
                    continue
                buf += self.ser.read(64)
                while 0xFD in buf:
                    end = buf.index(0xFD)
                    frame = bytes(buf[:end]); del buf[:end + 1]
                    i = frame.find(b'\xFE\xFE')
                    if i < 0:
                        continue
                    f = frame[i + 2:]
                    # odgovor radija: to=E0 (ili 00 za transceive), from=addr
                    if len(f) >= 3 and f[1] == self.addr and f[0] in (CTRL, 0x00):
                        self._direct = (f[0] == CTRL)
                        try:
                            self.parse(f[2:])
                        except Exception as e:
                            print('parse err', e, f.hex())
            except Exception:
                # port je pao usred rada (npr. radio se restartao) - reconnect
                self._drop_port()
                time.sleep(2.0)

    def parse(self, p):
        c = p[0]
        if c in (0x00, 0x03) and len(p) >= 6:
            f = parse_freq(p[1:6])
            if c == 0x03 and self._reading_b and self._direct:
                self._reading_b = False
                self.set('txfreq', f)           # sub VFO (B) = TX u split modu
            else:
                self.set('freq', f)             # main VFO = RX
        elif c in (0x01, 0x04) and len(p) >= 2:
            self.set('mode', MODES.get(p[1], '?'))
            if len(p) >= 3:
                self.set('filt', p[2])          # filter bajt uz mod (FIL1/2/3 = 1/2/3)
        elif c == 0x0F and len(p) >= 2:
            self.set('split', int(p[1] == 1))
        elif c == 0x11 and len(p) >= 2:
            self.set('att', int(p[1] == 0x20))
        elif c == 0x14 and len(p) >= 4:
            for k, sub in LEVELS.items():
                if p[1] == sub:
                    if sub == 0x0C:   # key speed: 0000=6WPM ... 0255=48WPM
                        self.set(k, round(6 + parse_lvl(p[2:4]) * 42 / 255))
                    else:
                        self.set(k, parse_lvl(p[2:4]))
        elif c == 0x15 and len(p) >= 4 and p[1] in METERS:
            raw = parse_lvl(p[2:4])
            # Ne prazni barove kada radio prijede u RX.
            if p[1] == 0x11 and (raw > 5 or self.state.get('ptt') or self._key_down):
                self.set('pwr_meter', raw)
            elif p[1] == 0x12 and (self.state.get('ptt') or self._key_down or (time.monotonic() - self._last_pwr_at < 0.8 and self._last_pwr_raw > 5)):
                self.set('swr', raw)
            if p[1] == 0x13:
                self.set('alc_meter', raw)
            if p[1] == 0x11:
                self._last_pwr_raw = raw
                self._last_pwr_at = time.monotonic()
                if raw > 5:
                    self._last_rf_positive_at = self._last_pwr_at
            if p[1] == 0x12 and self.swr_fault is None:
                now = time.monotonic()
                # CI-V PTT nije pouzdan za vanjski PTT ili CW break-in.
                # Pozitivna RF snaga je dodatni dokaz aktivne predaje.
                rf_active = (now - self._last_pwr_at < 1.2 and self._last_pwr_raw > 5)
                tx_active = bool(self.state.get('ptt') or self._key_down or rf_active)
                # Prikaz je 'sample and hold', ali zaštita obrađuje samo novi odgovor.
                # Bez dokaza o TX-u ne smijemo aktivirati alarm iz starog RX očitanja.
                if tx_active:
                    ratio = 1.0 + raw / 96.0 if raw <= 48 else 1.5 + (raw - 48) / 64.0
                    if ratio > SWR_LIMIT:
                        self.swr_fault = round(ratio, 2)
                        self._cw_cancel = True
                        self._cw_generation += 1
                        try:
                            self.key(False)
                        except Exception as exc:
                            print('[SWR TRIP] CW key release error:', exc, flush=True)
                        self.send(b'\x17', b'\xFF')
                        self.send(b'\x1C\x00', b'\x00')
                        self.set('ptt', 0)
                        self.on_swr_trip(self.swr_fault)
        elif c == 0x16 and len(p) >= 3:
            if p[1] == 0x02:
                self.set('preamp', p[2])
            for k, sub in FLAGS.items():
                if p[1] == sub:
                    self.set(k, p[2])
        elif c == 0x27 and len(p) >= 5 and p[1] == 0x00:      # scope (waterfall) podaci
            self._last_scope = time.time()
            seq, mx = int(f"{p[3]:02X}"), int(f"{p[4]:02X}")
            d = p[5:]
            if seq == 1 and len(d) >= 11:
                a, b = parse_freq(d[1:6]), parse_freq(d[6:11])
                self.sc = (max(0, a - b), a + b) if d[0] == 0 else (a, b)   # 0 = center mode
                self.scbuf = bytearray()
            elif seq > 1 and self.sc:
                self.scbuf += d
                if seq == mx:
                    # 0x01 = tip poruke "waterfall", zatim granice spektra, pa pikseli
                    self.on_scope(b'\x01' + struct.pack('>II', *self.sc) + bytes(self.scbuf))
        elif c == 0x1C and len(p) >= 3:
            if p[1] == 0x00:
                self.set('ptt', p[2])
            elif p[1] == 0x01:
                self.set('tuner', p[2])
        elif c in (0xFB, 0xFA):              # OK / NG potvrda naredbe
            if self._cw_wait_ack:
                self._cw_ack = 'ok' if c == 0xFB else 'ng'
                self._cw_wait_ack = False

    def apply(self, k, v):
        if k == 'freq':
            self.send(b'\x05', bcd_freq(v)); self.set('freq', int(v))
        elif k == 'mode' and v in MODE_ID:
            self.send(b'\x06', bytes([MODE_ID[v], 1])); self.set('mode', v)
        elif k == 'filter':                                   # FIL1/2/3 za trenutni mod
            m = MODE_ID.get(self.state.get('mode'))
            if m is not None:
                f = max(1, min(3, int(v)))
                self.send(b'\x06', bytes([m, f])); self.set('filt', f)
        elif k == 'vfo':
            self.send(b'\x07', {'A': b'\x00', 'B': b'\x01', 'X': b'\xB0', 'EQ': b'\xA0'}[v])
            self.send(b'\x03')
        elif k == 'cwspd':
            # IC-7300 CI-V: 14 0C -> 0000=6 WPM ... 0255=48 WPM (linearno!)
            wpm = max(6, min(48, int(v)))
            raw = int(round((wpm - 6) * 255 / 42))
            self.send(b'\x14\x0C', bcd_lvl(raw)); self.set('cwspd', wpm)
        elif k in LEVELS:
            self.send(b'\x14' + bytes([LEVELS[k]]), bcd_lvl(v)); self.set(k, int(v))
        elif k in FLAGS:
            self.send(b'\x16' + bytes([FLAGS[k]]), bytes([int(bool(v))])); self.set(k, int(bool(v)))
        elif k == 'preamp':
            self.send(b'\x16\x02', bytes([int(v)])); self.set('preamp', int(v))
        elif k == 'att':
            self.send(b'\x11', b'\x20' if v else b'\x00'); self.set('att', int(bool(v)))
        elif k == 'split':
            self.send(b'\x0F', bytes([int(bool(v))])); self.set('split', int(bool(v)))
        elif k == 'ptt':
            if bool(v) and self.swr_fault is not None:
                return  # SWR blokada do rucne potvrde
            self.send(b'\x1C\x00', bytes([int(bool(v))])); self.set('ptt', int(bool(v)))
        elif k == 'span':
            self.send(b'\x27\x15\x00', bcd_freq(v))
        elif k == 'tuner':
            self.send(b'\x1C\x01', bytes([int(v)]))
        elif k == 'powerbtn':
            # 18 01 = power ON (radi samo iz standbyja, tj. ako je radio
            # iskljucen preko softvera), 18 00 = power OFF
            self.send(b'\x18', b'\x01' if v else b'\x00')
            if v:
                def _reinit():
                    time.sleep(4.0)     # pricekaj boot radija
                    self.scope_init()
                    time.sleep(6.0)     # i ponovno za svaki slucaj
                    self.scope_init()
                threading.Thread(target=_reinit, daemon=True).start()
        elif k == 'cw':
            self.cw_send(str(v))                              # predaja CW teksta / makroa
        elif k == 'cw_stop':
            self.cw_stop()                                    # prekini makro predaju
        elif k == 'txfreq':
            self._want_txfreq = True                          # rucno osvjezi TX prikaz

    def scope_init(self):
        """Samo uključi CI-V izlaz scope podataka; ne mijenjaj LCD/SCOPE način."""
        self.send(b'\x27\x11\x01')
        self._last_scope = time.time()

    def read_initial_state(self):
        """Očitaj postavke radija bez mijenjanja njihovih vrijednosti."""
        commands = [b'\x03', b'\x04', b'\x0F', b'\x11',
                    b'\x1C\x00', b'\x1C\x01', b'\x15\x02']
        commands += [b'\x14' + bytes([sub]) for sub in LEVELS.values()]
        commands += [b'\x16' + bytes([sub]) for sub in (0x02, 0x22, 0x40, 0x41)]
        for cmd in commands:
            if not self.ser:
                break
            self.send(cmd)
            time.sleep(0.06)

    def poll(self):
        n = 0
        self.scope_init()
        self.read_initial_state()
        prev_split = prev_ptt = 0
        while not self.closed:
            split = 1 if self.state.get('split') else 0
            ptt = 1 if self.state.get('ptt') else 0
            if split and not prev_split:
                self._want_txfreq = True          # split upravo ukljucen
            if split and prev_ptt and not ptt:
                self._want_txfreq = True          # upravo zavrsio prijenos
            prev_split, prev_ptt = split, ptt

            if self._want_txfreq and split and not ptt:
                # TX = sub VFO (B). "Ples" VFO-om: odaberi B, procitaj, vrati na A.
                # Radi se SAMO na dogadjaj (ukljucen split / kraj TX / klik), pa se
                # prijem NE PREBACUJE s A - slusamo neprekidno na VFO A.
                self._want_txfreq = False
                self._reading_b = True
                self.send(b'\x07\x01'); time.sleep(0.05)
                self.send(b'\x03');    time.sleep(0.15)
                self.send(b'\x07\x00'); time.sleep(0.05)
                self.send(b'\x03')
            else:
                # SWR ima prioritet nad ostalim CI-V upitima. Tijekom TX-a
                # izbjegavamo nepotrebno citanje frekvencije i postavki.
                if not (ptt or self._key_down or self._cw_running):
                    self.send(b'\x03')
            tx_poll = bool(ptt or self._key_down or self._cw_running or
                           (time.monotonic() - self._last_pwr_at < 1.0 and self._last_pwr_raw > 5))
            if tx_poll:
                self.send(b'\x15\x12')  # SWR PRVI
                self.send(b'\x15\x11')  # RF snaga
                self.send(b'\x15\x13')  # ALC
            else:
                self.send(b'\x15\x11')
                self.send(b'\x15\x12')
                self.send(b'\x04'); self.send(b'\x15\x02')
                if self.ser and time.time() - self._last_scope > 8:
                    self.scope_init()
            # U RX-u resetiraj samo prikaz PWR/SWR; SWR zastita i CI-V
            # obrada ostaju nepromijenjene. Kod CW-a toleriraj kratke pauze
            # izmedu znakova i pricekaj da PWR ocitanje potvrdi prestanak RF-a.
            # Ne oslanjaj se iskljucivo na zadnji CI-V PWR odgovor:
            # moze izostati ili ostati stara vrijednost nakon TX-a.
            # Kratka odgoda cuva CW prikaz izmedu znakova, a timeout
            # pouzdano prazni oba bara kada vise nema aktivne predaje.
            if (not ptt and not self._key_down and not self._cw_running
                    and time.monotonic() - self._last_rf_positive_at >= 1.5):
                self.set('pwr_meter', 0)
                self.set('swr', 0)
                self.set('alc_meter', 0)
            if n % 8 == 0 and not tx_poll:
                # Čitaj i aktivni filter: promjena na LCD-u mora se vidjeti na webu.
                self.send(b'\x04')
                for sub in LEVELS.values():
                    self.send(b'\x14' + bytes([sub]))
                for sub in (0x02, 0x22, 0x40, 0x41):
                    self.send(b'\x16' + bytes([sub]))
                for q in (b'\x11', b'\x0F', b'\x1C\x00', b'\x1C\x01'):
                    self.send(q)
            n += 1
            time.sleep(0.25)


class YaesuRadio(Radio):
    # Manual SSB test only; CW and digital TX remain disabled.
    modes = {'1':'LSB','2':'USB','3':'CW','4':'FM','5':'AM','6':'RTTY','7':'CW-R','9':'RTTY-R','A':'USB','C':'FM'}
    def __init__(self, port, baud, addr, keyline):
        super().__init__(port, baud, addr, keyline)
        self.key_port = 'COM33'
        self.swr_fault = None
        self.state.update(model='FT-991A', rx_only=True, radio_connected=False)
        self.last_reply = 0
        self.ptt_ser = None
        self.ptt_lock = threading.RLock()
        self.ptt_started = 0.0
        self.digital_usb_ready = False
        self.tx_reply_at = 0.0
        self.digital_ptt = False
        self.cw_port = None
        self.cw_deadline = 0.0
        self.cw_owner = None
        self.state.update(y_s=None, y_po=None, y_alc=None, y_swr=None, y_hi_swr=None, width_code=None, narrow=None, freq_b=None, ui_vfo="A", y_anf=None, y_dnr=None, y_cont=None, y_nb=None, y_notch=None)
    def _open_port(self):
        try:
            self.ser = serial.Serial(self.port, self.baud, timeout=0.1,
                                     write_timeout=0.5, stopbits=serial.STOPBITS_TWO,
                                     rtscts=True)
            self.ser.dtr = False
            return True
        except Exception:
            self.ser = None
            return False
    def _drop_port(self):
        self.cw_stop()
        self.ssb_ptt(False)
        super()._drop_port()
        self.set('radio_connected', False)

    def ssb_ptt(self, down, digital=False):
        with self.ptt_lock:
            if not down:
                self.ptt_started = 0.0
                self.digital_ptt = False
                port, self.ptt_ser = self.ptt_ser, None
                if port is not None:
                    try:
                        port.rts = False
                        port.dtr = False
                    finally:
                        port.close()
                return
            if self._cw_running or self.closed or not self.ser or not self.state.get('radio_connected') or time.monotonic()-self.last_reply > 3 or self.state.get('mode') not in ('USB','LSB') or self.swr_fault is not None:
                raise RuntimeError('Yaesu PTT: radio not ready')
            if digital and not self.digital_usb_ready: raise RuntimeError("Yaesu: USB mode not confirmed")
            if self.ptt_ser is not None: raise RuntimeError("Yaesu: PTT already active")
            port = serial.Serial(port=None, baudrate=38400, rtscts=False, dsrdtr=False, timeout=0.1)
            port.port = self.key_port
            port.rts = False
            port.dtr = False
            try:
                port.open()
                port.rts = True
                self.ptt_ser = port
                self.digital_ptt = digital
                self.ptt_started = time.monotonic()
            except Exception:
                port.close()
                raise

    def cat(self, cmd):
        with self.lock:
            if self.closed or not self.ser: return
            try: self.ser.write((cmd+';').encode('ascii'))
            except Exception: self._drop_port()
    def send(self, cmd, data=b''):
        if cmd == b'\x1c\x00': self.cat('TX0' if data == b'\x00' else 'TX')
    def key(self, down):
        with self.ptt_lock:
            if down and (self._cw_cancel or not self.cw_port or not self._cw_running):
                return
            if self.cw_port is not None:
                self.cw_port.dtr = bool(down)
            self._key_down = bool(down)
            self.on_cw_key(bool(down))

    def cw_stop(self):
        with self.ptt_lock:
            self._cw_cancel = True
            self._cw_generation += 1
            port, self.cw_port = self.cw_port, None
            if port is not None:
                try:
                    port.dtr = False
                    port.rts = False
                except Exception as exc:
                    print('[CW] release error:', exc)
                finally:
                    port.close()
            self._key_down = False
            self._cw_running = False
            self.cw_deadline = 0.0
            self.cw_owner = None
            self.on_cw_key(False)
            self.ssb_ptt(False)

    def cw_send(self, text):
        data = ''.join(c for c in str(text).replace('(call)', self.callsign or '').upper()[:120] if c in self.MORSE or c == ' ')
        if not data.strip(): return
        with self.ptt_lock:
            if self._cw_running or self.ptt_ser or self.state.get('ptt') or self.closed or not self.ser or not self.state.get('radio_connected') or time.monotonic()-self.last_reply > 3 or self.swr_fault is not None:
                raise RuntimeError('CW: radio not ready or TX active')
            if self.state.get('mode') not in ('CW','CW-R'):
                raise RuntimeError('CW: select CW mode first')
            port = serial.Serial(port=None, baudrate=38400, rtscts=False, dsrdtr=False, timeout=0.1)
            port.port = self.key_port
            port.rts = False
            port.dtr = False
            try: port.open()
            except Exception:
                port.close()
                raise
            self.cw_port = port
            self._cw_cancel = False
            self._cw_running = True
            self._cw_generation += 1
            generation = self._cw_generation
            self.cw_deadline = time.monotonic()+120
        def valid():
            return generation == self._cw_generation and not self._cw_cancel and not self.closed and self.swr_fault is None and time.monotonic()-self.last_reply <= 3 and time.monotonic() < self.cw_deadline and self.state.get('mode') in ('CW','CW-R')
        def wait(t):
            end = time.perf_counter()+t
            while valid() and time.perf_counter()<end:
                time.sleep(min(0.005,max(0,end-time.perf_counter())))
        def worker():
            try:
                words = data.split()
                for wi, word in enumerate(words):
                    for ci, ch in enumerate(word):
                        u = 1.2/max(4,min(60,self.state.get('cwspd') or 20))
                        for ei, el in enumerate(self.MORSE[ch]):
                            with self.ptt_lock:
                                if not valid(): return
                                self.key(True)
                            wait(u if el == '.' else 3*u)
                            with self.ptt_lock:
                                if not valid(): return
                                self.key(False)
                            if ei+1<len(self.MORSE[ch]): wait(u)
                        if ci+1<len(word): wait(3*u)
                    if wi+1<len(words): wait(7*u)
            except Exception as exc:
                print('[CW] error:', exc)
            finally:
                with self.ptt_lock:
                    if generation == self._cw_generation: self.cw_stop()
        threading.Thread(target=worker, daemon=True).start()

    def power_switch(self, on):
        # Do not power-cycle during RF transmission.
        if self.ptt_ser or self._cw_running or self.state.get('ptt'):
            raise RuntimeError('POWER: prvo STOP TX')
        with self.lock:
            if self.closed or not self.ser:
                raise RuntimeError(f'POWER: {self.port} nije dostupan; provjeri napajanje i USB')
            port = self.ser
            port.write(b';')  # wake/dummy data per CAT manual
            time.sleep(1.2)
            if self.closed or self.ser is not port:
                raise RuntimeError('POWER: CAT port se odspojio')
            port.write(b'PS1;' if on else b'PS0;')
        print('[YAESU POWER]', 'ON' if on else 'OFF', 'command sent', flush=True)
        if not on:
            self.digital_usb_ready = False
            self.set('radio_connected', False)

    def apply(self, k, v):
        if k == 'powerbtn': self.power_switch(bool(v))
        elif k == 'freq' and 30000 <= int(v) <= 470000000: self.cat('FA%09d' % int(v))
        elif k == 'mode':
            m = next((m for m,n in self.modes.items() if n == v), None)
            if m: self.cat('MD0'+m)
        elif k == 'vfo':
            # FT-991A receives on A; B is recalled by swapping registers.
            if self.state.get('ptt'): return
            active = self.state.get('ui_vfo','A')
            if v == 'X' or (v in ('A','B') and v != active):
                if not self.state.get('radio_connected'): return
                self.cat('SV'); self.set('ui_vfo', 'B' if active == 'A' else 'A')
            elif v == 'EQ': self.cat('AB')
            self.cat('FA'); self.cat('FB'); self.cat('MD0')
        elif k in ('y_anf','y_dnr','y_cont','y_nb','y_notch'):
            prefix, digits = {'y_anf':('BC0',1),'y_dnr':('NR0',1),'y_cont':('CO00',4),'y_nb':('NB0',1),'y_notch':('BP00',3)}[k]
            self.cat(prefix + str(int(bool(v))).zfill(digits)); self.cat(prefix)
        elif k == 'width':
            mode = self.state.get('mode')
            if mode not in ('USB','LSB','CW','CW-R','RTTY','RTTY-R'): return
            code = int(v)
            nar = self.state.get('narrow')
            if nar is None: return
            allowed = range(0,10) if nar and mode in ('USB','LSB') else range(0,11) if nar else (0,*range(9,22)) if mode in ('USB','LSB') else (0,*range(10,18))
            if code not in allowed or (mode in ('CW','CW-R') and not nar and code == 10): return
            self.cat('SH0%02d' % code); self.cat('SH0')
        elif k == 'narrow':
            self.cat('NA0%d' % int(bool(v))); self.cat('NA0'); self.cat('SH0')
        elif k == 'ptt': self.ssb_ptt(bool(v))
        elif k == 'cw': self.cw_send(v)
        elif k == 'cw_stop': self.cw_stop()
        elif k == 'power':
            # Shared UI uses 0..255; Yaesu PC uses watts.
            watts = max(5, min(100, round(int(v)*100/255)))
            if self.state.get('freq', 0) >= 144000000: watts = min(50, watts)
            self.cat('PC%03d' % watts); self.cat('PC')
        elif k == 'cwspd':
            self.cat('KS%03d' % max(4, min(60, int(v)))); self.cat('KS')
        elif k in ('af','rf','sql'):
            self.cat({'af':'AG0','rf':'RG0','sql':'SQ0'}[k]+'%03d'%max(0,min(255,int(v))))
    def check_yaesu_swr(self, raw):
        ratio = 1.0 + raw / 130.0
        with self.ptt_lock:
            if self.swr_fault is not None or not (self.ptt_ser or self._cw_running or self.state.get('ptt')):
                return
            if ratio <= SWR_LIMIT:
                return
            self.swr_fault = round(ratio, 2)
            self._cw_cancel = True
            print(f'[YAESU SWR TRIP] raw={raw} estimated={ratio:.3f}:1', flush=True)
            try:
                self.cw_stop()
            except Exception as exc:
                print('[YAESU SWR] CW release:', exc, flush=True)
            try:
                self.ssb_ptt(False)
            except Exception as exc:
                print('[YAESU SWR] RTS release:', exc, flush=True)
        self.cat('TX0')
        self.on_swr_trip(self.swr_fault)

    def reader(self):
        buf = b''
        while not self.closed:
            try:
                if not self.ser:
                    self.set('radio_connected',False); self._open_port(); buf=b''; time.sleep(1); continue
                buf += self.ser.read(64)
                while b';' in buf:
                    raw,buf=buf.split(b';',1); r=raw.decode('ascii','ignore')
                    if re.fullmatch(r'FA[0-9]{9}',r): self.set('freq',int(r[2:]))
                    elif re.fullmatch(r'FB[0-9]{9}',r): self.set('freq_b',int(r[2:]))
                    elif re.fullmatch(r'(BC0|NR0|NB0)[01]',r): self.set({'BC0':'y_anf','NR0':'y_dnr','NB0':'y_nb'}[r[:3]],int(r[-1]))
                    elif re.fullmatch(r'CO00000[01]',r): self.set('y_cont',int(r[-1]))
                    elif re.fullmatch(r'BP0000[01]',r): self.set('y_notch',int(r[-1]))
                    elif re.fullmatch(r'SH0[0-9]{2}',r): self.set('width_code',int(r[3:]))
                    elif re.fullmatch(r'NA0[01]',r): self.set('narrow',int(r[-1]))
                    elif re.fullmatch(r'MD0[0-9A-F]',r):
                        self.digital_usb_ready = r[-1] == '2'
                        self.set('mode',self.modes.get(r[-1],'?'))
                    elif re.fullmatch(r'TX[012]',r):
                        self.tx_reply_at = time.monotonic()
                        self.set('ptt',int(r[-1]!='0'))
                    elif re.fullmatch(r'RM[1456][0-9]{3}',r):
                        value=int(r[3:])
                        if value > 255: continue
                        self.set({'1':'y_s','4':'y_alc','5':'y_po','6':'y_swr'}[r[2]],value)
                        if r[2] == '5':
                            self._last_pwr_raw = value
                            self._last_pwr_at = time.monotonic()
                        elif r[2] == '6': self.check_yaesu_swr(value)
                    elif re.fullmatch(r'RI0[01]',r): self.set('y_hi_swr',int(r[-1]))
                    elif re.fullmatch(r'(AG0|RG0|SQ0)[0-9]{3}',r): self.set({'AG0':'af','RG0':'rf','SQ0':'sql'}[r[:3]],int(r[3:]))
                    elif re.fullmatch(r'PC[0-9]{3}',r): self.set('power',round(min(100,int(r[2:]))*255/100))
                    elif re.fullmatch(r'KS[0-9]{3}',r): self.set('cwspd',int(r[2:]))
                    else: continue
                    self.last_reply=time.monotonic(); self.set('radio_connected',True)
                if len(buf)>4096: buf=b''
            except Exception: self._drop_port(); time.sleep(1)
    def poll(self):
        while not self.closed:
            if time.monotonic()-self.last_reply>3:
                self.cw_stop(); self.set('radio_connected',False)
            if self.ptt_started and (time.monotonic()-self.ptt_started>(15 if self.digital_ptt else 30) or (self.digital_ptt and not self.digital_usb_ready) or self.state.get('mode') not in ('USB','LSB')): self.ssb_ptt(False)
            for cmd in ('FA','FB','MD0','TX','RM1','RM4','RM5','RM6','RI0','AG0','RG0','SQ0','PC','KS','NA0','SH0','BC0','NR0','NB0','CO00','BP00'):
                if self.closed: break
                self.cat(cmd); time.sleep(.08)
                if self.ptt_ser or self._cw_running or self.state.get('ptt'):
                    self.cat('RM6'); time.sleep(.08)

class RadioSwitch:
    def __init__(self, radio, profiles):
        object.__setattr__(self,'current',radio)
        object.__setattr__(self,'profiles',profiles)
        object.__setattr__(self,'model','IC-7300')
        object.__setattr__(self,'yaesu_key_port','COM33')
    def __getattr__(self,k): return getattr(self.current,k)
    def __setattr__(self,k,v): setattr(self.current,k,v)
    def switch(self, model):
        old=self.current
        callbacks={k:getattr(old,k) for k in ('on_change','on_scope','on_cw_key','on_swr_trip','callsign')}
        old.cw_stop(); old.closed=True; old._drop_port()
        for t in self.threads: t.join(4)
        if any(t.is_alive() for t in self.threads): raise RuntimeError('Stari CAT nije zaustavljen; restart ICweb')
        port,baud,addr,keyline=self.profiles[model]
        new=(Radio if model=='IC-7300' else YaesuRadio)(port,baud,addr,keyline)
        if model == 'FT-991A': new.key_port = self.yaesu_key_port
        for k,v in callbacks.items(): setattr(new,k,v)
        object.__setattr__(self,'current',new); object.__setattr__(self,'model',model)
        new.state.update(model=model,rx_only=False)
        self.launch()
    def launch(self):
        ts=[threading.Thread(target=f,daemon=True) for f in (self.current.reader,self.current.poll)]
        object.__setattr__(self,'threads',ts)
        for t in ts:t.start()

def ulaw_enc(x):
    x = np.clip(x, -1, 1)
    y = np.sign(x) * np.log1p(255 * np.abs(x)) / np.log(256)
    return ((y + 1) / 2 * 255 + 0.5).astype(np.uint8)


def ulaw_dec(b):
    y = b.astype(np.float32) / 255 * 2 - 1
    return (np.sign(y) * (256 ** np.abs(y) - 1) / 255).astype(np.float32)


def resolve_audio_device(spec, direction):
    if spec is None or isinstance(spec, int):
        return spec
    if str(spec).isdigit():
        return int(spec)
    if isinstance(spec, dict):
        hosts = sd.query_hostapis()
        for i,d in enumerate(sd.query_devices()):
            if d['name']==spec.get('name') and hosts[d['hostapi']]['name']==spec.get('host') and d['max_'+direction+'_channels']:
                return i
        raise ValueError('Saved audio device unavailable: '+str(spec))
    def norm(name):
        return re.sub(r'[^a-z0-9]', '', name.lower())
    target = norm(spec)
    hosts = sd.query_hostapis()
    matches = []
    for i, d in enumerate(sd.query_devices()):
        if not d['max_' + direction + '_channels']:
            continue
        name = norm(d['name'])
        if target not in name and not (name == target):
            continue
        host = hosts[d['hostapi']]['name']
        priority = {'Windows DirectSound': 0, 'MME': 1, 'Windows WASAPI': 2}.get(host, 3)
        matches.append((priority, i, d['name'], host))
    if not matches:
        raise ValueError('Audio device not found: ' + str(spec))
    _, i, name, host = min(matches)
    print('[AUDIO]', direction, i, name, host, flush=True)
    return i


class Audio:
    """RX: USB codec -> 8 kHz u-law -> web. TX: web -> 8 kHz u-law -> USB codec."""
    def __init__(self, dev_in, dev_out, rate=8000, gain=3.0):
        self.dev_in, self.dev_out, self.k = dev_in, dev_out, 48000 // rate
        self.rx_scale = 1.0
        self.tx_scale = 1.0
        self.gain = float(gain)      # RX pojacanje prije slanja u browser (1 = bez)
        self.txbuf = np.zeros(0, np.float32)
        self.lock = threading.Lock()
        self.emit = lambda b: None
        self.audio_scope_enabled = lambda: False
        self.scope_samples = np.zeros(8192, np.float32)
        self.scope_window = np.hanning(8192)
        self.scope_count = 0
        self.scope_tick = 0
        self.ft8_sink = None  # Neovisna kopija originalnog 48 kHz RX audija
        self.ft8_wave = None
        self.ft8_pos = 0
        self.ft8_done = threading.Event()

    def start(self, emit):
        self.emit = emit
        self.scope_samples.fill(0)
        self.scope_count = self.scope_tick = 0
        self.inp = self.out = None
        try:
            self._start_streams()
        except Exception as exc:
            for name in ('inp', 'out'):
                stream = getattr(self, name, None)
                if stream is not None:
                    stream.close()
                    setattr(self, name, None)
            print('Audio offline:', exc)

    def _start_streams(self):
        if self.dev_in is not None:
            self.inp = sd.InputStream(device=resolve_audio_device(self.dev_in, "input"), samplerate=48000, channels=1,
                                      blocksize=1920, dtype='float32', callback=self.on_in)
            self.inp.start()
            print("[AUDIO] RX active", flush=True)
        if self.dev_out is not None:
            self.out = sd.OutputStream(device=resolve_audio_device(self.dev_out, "output"), samplerate=48000, channels=1,
                                       blocksize=960, dtype='float32', callback=self.on_out)
            self.out.start()
            print("[AUDIO] TX stream active", flush=True)

    def on_in(self, data, frames, t, status):
        if self.ft8_sink is not None:
            self.ft8_sink(data[:, 0])
        x = data[:, 0]
        if self.audio_scope_enabled():
            n = min(len(x), len(self.scope_samples))
            if n:
                self.scope_samples[:-n] = self.scope_samples[n:]
                self.scope_samples[-n:] = x[-n:]
                self.scope_count += n
                self.scope_tick += 1
                if self.scope_count >= 8192 and self.scope_tick >= 3:
                    self.scope_tick = 0
                    mag = np.abs(np.fft.rfft(self.scope_samples * self.scope_window)) * (2 / self.scope_window.sum())
                    db = 20 * np.log10(np.maximum(mag, 1e-9))
                    bins = np.interp(np.linspace(0, 4000, 475), np.arange(len(db))*48000/8192, db)
                    pixels = np.clip((bins + 110)*160/100, 0, 160).astype(np.uint8)
                    self.emit(b'\x04' + pixels.tobytes())
        else:
            self.scope_count = self.scope_tick = 0
        # jednostavno decimiranje 48k -> 8k (prosjek grupa od 6 uzoraka)
        x = x[:len(x) // self.k * self.k].reshape(-1, self.k).mean(axis=1)
        self.emit(b'\x02' + ulaw_enc(np.clip(x * self.gain * self.rx_scale, -1, 1)).tobytes())

    def on_out(self, out, frames, t, status):
        out.fill(0)
        with self.lock:
            if self.ft8_wave is not None:
                remaining = len(self.ft8_wave) - self.ft8_pos
                n = min(frames, remaining)
                if n:
                    out[:n, 0] = self.ft8_wave[self.ft8_pos:self.ft8_pos+n] * self.tx_scale
                    self.ft8_pos += n
                if self.ft8_pos >= len(self.ft8_wave):
                    self.ft8_wave = None
                    self.ft8_done.set()
                return
            n = min(frames, len(self.txbuf))
            out[:n, 0] = self.txbuf[:n] * self.tx_scale
            self.txbuf = self.txbuf[n:]

    def ft8_start(self, samples):
        with self.lock:
            self.txbuf = np.zeros(0, np.float32)
            self.ft8_wave = samples
            self.ft8_pos = 0
            self.ft8_done.clear()

    def ft8_replace_at_offset(self, samples, offset):
        """Replace remaining audio in-place, preserving the current FT8 time axis.

        samples is the complete new message waveform (48 kHz, trimmed to signal).
        offset is elapsed samples since the nominal waveform start.
        """
        with self.lock:
            if self.ft8_wave is None:
                return False
            if offset < 0 or offset >= len(samples):
                return False
            self.ft8_wave = samples[offset:]
            self.ft8_pos = 0
            self.ft8_done.clear()
            return True

    def ft8_stop(self):
        with self.lock:
            self.ft8_wave = None
            self.ft8_pos = 0
            self.ft8_done.set()

    def play(self, b):
        x = ulaw_dec(np.frombuffer(b, np.uint8))
        up = np.interp(np.arange(len(x) * self.k) / self.k, np.arange(len(x)), x).astype(np.float32)
        with self.lock:
            self.txbuf = np.concatenate([self.txbuf, up])[-24000:]




FT8_SNR_OFFSET_DB = 11.0  # Empirijska kalibracija prema WSJT-X; promijeni po potrebi.

class FT8Capture:
    """RX only: snima i automatski dekodira UTC FT8 periode.
    Callback ne blokira audio nit; nema RF predaje.
    """
    def __init__(self, folder):
        # RX PCM salje se dekoderu iz RAM-a putem stdin; bez RX WAV datoteka.
        self.folder = None
        self.q = queue.Queue(maxsize=300)
        self.running = True
        self.status = {'enabled': True, 'sample_rate': 12000, 'decoder': 'nije instaliran',
                       'last_file': '', 'period_utc': '', 'samples': 0, 'dropped': 0,
                       'level': 0.0, 'error': '', 'messages': [], 'decode_count': 0, 'decode_ms': 0,
                       'total_decoded': 0, 'last_decoded_utc': '', 'decoding': False}
        self.decoder_exe = Path(__file__).with_name('decode_ft8.exe')
        self.decoder_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix='ft8_decode')
        self.decode_future = None
        self.status_lock = threading.Lock()
        self.band_generation = 0
        self.history_band = None
        self.status['decoder'] = 'spreman' if self.decoder_exe.is_file() else 'nije instaliran (decode_ft8.exe)'
        self.worker = threading.Thread(target=self._work, daemon=True)
        self.worker.start()

    def feed(self, samples):
        try:
            self.q.put_nowait((time.time(), samples.copy()))
        except queue.Full:
            self.status['dropped'] += 1

    def _save(self, period, pieces):
        if not pieces:
            return
        data = np.concatenate(pieces)
        # Audio ulaz 48 kHz -> 12 kHz, jednostavni FIR anti-aliasing.
        taps = np.hamming(65)
        taps *= np.sinc(2 * 5000 / 48000 * (np.arange(65) - 32))
        taps /= taps.sum()
        filtered = np.convolve(data, taps, mode='same')[::4]
        # Rano FT8 dekodiranje: decoder ocekuje cijelih 15 s / 180000 uzoraka.
        # Nedostajuci kraj periode popunjava se tišinom; vremenski binovi ostaju isti.
        pcm = (np.clip(filtered[:180000], -1, 1) * 32767).astype('<i2')
        if len(pcm) < 180000:
            pcm = np.pad(pcm, (0, 180000 - len(pcm)))
        name = datetime.datetime.fromtimestamp(period * 15, datetime.timezone.utc).strftime('ft8_%Y%m%d_%H%M%S_UTC.wav')
        self.status.update(last_file='', period_utc=name[4:19], samples=len(pcm),
                           level=round(float(np.sqrt(np.mean(filtered**2))), 5), error='')
        if self.decoder_exe.is_file():
            self.status['decoder'] = 'spreman'
            if self.decode_future is None or self.decode_future.done():
                self.status['decoding'] = True
                self.decode_future = self.decoder_pool.submit(self._decode, pcm.tobytes(), name[4:19], self.band_generation)
            else:
                self.status['error'] = 'Dekoder jos radi; preskocena jedna perioda'
        else:
            self.status['decoder'] = 'nije instaliran (decode_ft8.exe)'

    def clear_band_history(self, band):
        # Zaboravi stare dekodirane poruke; rezultat starog zadatka ne smije ih vratiti.
        with self.status_lock:
            if self.history_band == band:
                return
            self.history_band = band
            self.band_generation += 1
            self.status.update(messages=[], decode_count=0, last_decoded_utc='')

    def _decode(self, pcm_bytes, period_utc, generation):
        t0 = time.monotonic()
        try:
            # Windows: koristi pripadajuce MSYS2 UCRT64 DLL-ove ako su instalirani.
            env = os.environ.copy()
            ucrt = Path(r'C:\msys64\ucrt64\bin')
            if ucrt.is_dir():
                env['PATH'] = str(ucrt) + os.pathsep + env.get('PATH', '')
            # Sirovi PCM s16le 12 kHz ide iz RAM-a izravno kroz stdin.
            # Potreban je decode_ft8.exe kompajliran iz decode_ft8_STDIN.c.
            result = subprocess.run([str(self.decoder_exe), '-stdin'],
                                    input=pcm_bytes, env=env, capture_output=True,
                                    timeout=12,
                                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
            result_stdout = result.stdout.decode('utf-8', 'replace')
            result_stderr = result.stderr.decode('utf-8', 'replace')
            # SNR dijagnostika ostaje u stderr dekodera, bez ispisa u terminal.
            if result.returncode != 0:
                raise RuntimeError((result_stderr or result_stdout or 'decoder failed')[-400:])
            messages = []
            # Novi dekoder: HHMMSS SNR=+/-dB dt audioHz ~ message; stari: HHMMSS score dt audioHz ~ message
            pattern = re.compile(r'^\s*(\d{6})\s+(SNR=)?(NA|[+-]?\d+(?:\.\d+)?)\s+([+-]?\d+(?:\.\d+)?)\s+(\d+(?:\.\d+)?)\s+~\s+(.+)$')
            for line in result_stdout.splitlines():
                m = pattern.match(line)
                if m:
                    messages.append({'utc': period_utc[9:11]+':'+period_utc[11:13]+':'+period_utc[13:15],
                                     'score': m.group(3), 'snr': round(float(m.group(3)) + FT8_SNR_OFFSET_DB, 1) if m.group(2) and m.group(3) != 'NA' else None, 'dt': m.group(4),
                                     'hz': round(float(m.group(5))), 'text': m.group(6).strip()})
            with self.status_lock:
                if generation != self.band_generation:
                    return  # Dekodiranje je započelo prije promjene banda.
                # Zadnjih 12 perioda, najnovije poruke na vrhu tablice.
                history = [m for m in self.status['messages'] if m.get('period') != period_utc]
                for msg in messages:
                    msg['period'] = period_utc
                history = messages + history
                keep_periods = list(dict.fromkeys(m['period'] for m in history))[:12]
                history = [m for m in history if m['period'] in keep_periods][:250]
                self.status.update(messages=history, decode_count=len(messages),
                                   total_decoded=self.status['total_decoded'] + len(messages),
                                   last_decoded_utc=period_utc,
                                   decode_ms=round((time.monotonic()-t0)*1000), error='')
                self.status['decoding'] = False
        except Exception as exc:
            with self.status_lock:
                self.status['error'] = 'FT8 dekoder: ' + str(exc)
                self.status['decoding'] = False

    def _work(self):
        # FT8 signal traje oko 12,64 s. Pokreni dekoder prije kraja
        # 15-sekundne periode kako bi AUTO SEQ stigao pripremiti odgovor.
        # Jedno dekodiranje po periodi; na granici samo fallback.
        EARLY_AT_SEC = 13.2
        current = None
        pieces = []
        early_done = False
        while self.running:
            try:
                ts, samples = self.q.get(timeout=0.5)
                period = int(ts // 15)
                if current is None:
                    current = period
                if period != current:
                    if not early_done:
                        self._save(current, pieces)
                    current, pieces, early_done = period, [], False
                if not early_done:
                    pieces.append(samples)
                    if (ts - period * 15) >= EARLY_AT_SEC:
                        early_done = True
                        self._save(period, pieces)
                        pieces = []
            except queue.Empty:
                continue
            except Exception as e:
                self.status['error'] = str(e)

class FT4Capture:
    """RX only: rano dekodira FT4 unutar UTC periode.
    Callback ne blokira audio nit; nema RF predaje.
    """
    def __init__(self, folder):
        # RX PCM salje se dekoderu iz RAM-a putem stdin; bez RX WAV datoteka.
        self.folder = None
        self.q = queue.Queue(maxsize=300)
        self.running = True
        self.status = {'enabled': True, 'sample_rate': 12000, 'decoder': 'nije instaliran',
                       'last_file': '', 'period_utc': '', 'samples': 0, 'dropped': 0,
                       'level': 0.0, 'error': '', 'messages': [], 'decode_count': 0, 'decode_ms': 0,
                       'total_decoded': 0, 'last_decoded_utc': '', 'decoding': False}
        self.decoder_exe = Path(__file__).with_name('decode_ft8.exe')
        self.decoder_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix='ft4_decode')
        self.decode_future = None
        self.status_lock = threading.Lock()
        self.band_generation = 0
        self.history_band = None
        self.status['decoder'] = 'spreman' if self.decoder_exe.is_file() else 'nije instaliran (decode_ft8.exe)'
        self.worker = threading.Thread(target=self._work, daemon=True)
        self.worker.start()

    def feed(self, samples):
        try:
            self.q.put_nowait((time.time(), samples.copy()))
        except queue.Full:
            self.status['dropped'] += 1

    def _save(self, period, pieces):
        if not pieces:
            return
        data = np.concatenate(pieces)
        # Audio ulaz 48 kHz -> 12 kHz, jednostavni FIR anti-aliasing.
        taps = np.hamming(65)
        taps *= np.sinc(2 * 5000 / 48000 * (np.arange(65) - 32))
        taps /= taps.sum()
        filtered = np.convolve(data, taps, mode='same')[::4]
        # Dekoderu uvijek daj 7,5 s PCM-a: nakon ranog snimanja
        # preostale uzorke dopuni nulama. Time ostaju isti FT4 time-binovi.
        pcm = (np.clip(filtered[:90000], -1, 1) * 32767).astype('<i2')
        if len(pcm) < 90000:
            pcm = np.pad(pcm, (0, 90000 - len(pcm)))
        name = datetime.datetime.fromtimestamp(period * 7.5, datetime.timezone.utc).strftime('ft4_%Y%m%d_%H%M%S_UTC.wav')
        self.status.update(last_file='', period_utc=name[4:19], samples=len(pcm),
                           level=round(float(np.sqrt(np.mean(filtered**2))), 5), error='')
        if self.decoder_exe.is_file():
            self.status['decoder'] = 'spreman'
            if self.decode_future is None or self.decode_future.done():
                self.status['decoding'] = True
                self.decode_future = self.decoder_pool.submit(self._decode, pcm.tobytes(), period, self.band_generation)
            else:
                self.status['error'] = 'Dekoder jos radi; preskocena jedna perioda'
        else:
            self.status['decoder'] = 'nije instaliran (decode_ft8.exe)'

    def clear_band_history(self, band):
        # Zaboravi stare dekodirane poruke; rezultat starog zadatka ne smije ih vratiti.
        with self.status_lock:
            if self.history_band == band:
                return
            self.history_band = band
            self.band_generation += 1
            self.status.update(messages=[], decode_count=0, last_decoded_utc='')

    def _decode(self, pcm_bytes, period_number, generation):
        period_utc = datetime.datetime.fromtimestamp(period_number * 7.5, datetime.timezone.utc).strftime('%Y%m%d_%H%M%S') + ('_5' if period_number % 2 else '_0')
        t0 = time.monotonic()
        try:
            # Windows: koristi pripadajuce MSYS2 UCRT64 DLL-ove ako su instalirani.
            env = os.environ.copy()
            ucrt = Path(r'C:\msys64\ucrt64\bin')
            if ucrt.is_dir():
                env['PATH'] = str(ucrt) + os.pathsep + env.get('PATH', '')
            # Sirovi PCM s16le 12 kHz ide iz RAM-a izravno kroz stdin.
            # Potreban je decode_ft8.exe kompajliran iz decode_ft8_STDIN.c.
            result = subprocess.run([str(self.decoder_exe), '-ft4', '-stdin'],
                                    input=pcm_bytes, env=env, capture_output=True,
                                    timeout=6,
                                    creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
            result_stdout = result.stdout.decode('utf-8', 'replace')
            result_stderr = result.stderr.decode('utf-8', 'replace')
            # SNR dijagnostika ostaje u stderr dekodera, bez ispisa u terminal.
            if result.returncode != 0:
                raise RuntimeError((result_stderr or result_stdout or 'decoder failed')[-400:])
            messages = []
            # Novi dekoder: HHMMSS SNR=+/-dB dt audioHz ~ message; stari: HHMMSS score dt audioHz ~ message
            pattern = re.compile(r'^\s*(\d{6})\s+(SNR=)?(NA|[+-]?\d+(?:\.\d+)?)\s+([+-]?\d+(?:\.\d+)?)\s+(\d+(?:\.\d+)?)\s+~\s+(.+)$')
            for line in result_stdout.splitlines():
                m = pattern.match(line)
                if m:
                    messages.append({'utc': period_utc[9:11]+':'+period_utc[11:13]+':'+period_utc[13:15],
                                     'score': m.group(3), 'snr': round(float(m.group(3)), 1) if m.group(2) and m.group(3) != 'NA' else None, 'dt': m.group(4),
                                     'hz': round(float(m.group(5))), 'text': m.group(6).strip()})
            with self.status_lock:
                if generation != self.band_generation:
                    return  # Dekodiranje je započelo prije promjene banda.
                # Zadnjih 12 perioda, najnovije poruke na vrhu tablice.
                history = [m for m in self.status['messages'] if m.get('period') != period_utc]
                for msg in messages:
                    msg['period'] = period_utc
                history = messages + history
                keep_periods = list(dict.fromkeys(m['period'] for m in history))[:12]
                history = [m for m in history if m['period'] in keep_periods][:250]
                self.status.update(messages=history, decode_count=len(messages),
                                   total_decoded=self.status['total_decoded'] + len(messages),
                                   last_decoded_utc=period_utc,
                                   decode_ms=round((time.monotonic()-t0)*1000), error='')
                self.status['decoding'] = False
        except Exception as exc:
            with self.status_lock:
                self.status['error'] = 'FT4 dekoder: ' + str(exc)
                self.status['decoding'] = False

    def _work(self):
        # FT4 traje 105 * 0,048 = 5,04 s. Ostavimo marginu za
        # kasniji start, audio callback i mali vremenski pomak.
        # Rano dekodiranje jednom po periodi, bez ponovnog dekodiranja
        # istog perioda na granici 7,5 s.
        EARLY_AT_SEC = 5.65
        current = None
        pieces = []
        early_done = False
        while self.running:
            try:
                ts, samples = self.q.get(timeout=0.5)
                period = int(ts // 7.5)
                if current is None:
                    current = period
                if period != current:
                    # Ako nismo stigli rano dekodirati, zadrzi stari
                    # fallback na kraju periode (npr. audio zastoj).
                    if not early_done:
                        self._save(current, pieces)
                    current, pieces, early_done = period, [], False
                pieces.append(samples)
                if not early_done and (ts - period * 7.5) >= EARLY_AT_SEC:
                    early_done = True
                    self._save(period, pieces)
                    pieces = []  # Ostatak RX periode ne treba cuvati.
            except queue.Empty:
                continue
            except Exception as e:
                self.status['error'] = str(e)

class FT8ManualTX:
    """FT8 TX s ponavljanjem i opcijskim AUTO SEQ po dekodiranim DX porukama."""
    def __init__(self, radio, audio, app):
        self.radio, self.audio, self.app = radio, audio, app
        self.lock = threading.Lock()
        self.cancel = threading.Event()
        self.phase = 'idle'
        self.message = ''
        self.error = ''
        self.slot = None
        self.frequency = 1500
        self.thread = None
        self.generator = Path(__file__).with_name('gen_ft8.exe')
        self.repeat = False
        self.dx_call = ''
        self.my_call = ''
        self.attempts = 0
        self.max_attempts = 5
        self.started_at = 0.0
        self.auto_seq = False
        self.step = 0
        self.last_rx = ''
        self.last_rx_period = ''
        self.rx_report = ''
        self.sent_report = '-10'
        self.last_processed = ''
        self.completed = False
        self.cq_mode = False

    def status(self):
        with self.lock:
            return {'phase': self.phase, 'message': self.message, 'error': self.error,
                    'slot': self.slot, 'frequency': self.frequency,
                    'generator': self.generator.is_file(), 'repeat': self.repeat,
                    'attempts': self.attempts, 'max_attempts': self.max_attempts, 'dx_call': self.dx_call,
                    'auto_seq': self.auto_seq, 'step': self.step, 'last_rx': self.last_rx,
                    'last_rx_period': self.last_rx_period, 'rx_report': self.rx_report,
                    'sent_report': self.sent_report, 'completed': self.completed, 'cq_mode': self.cq_mode}

    def _set(self, phase, error=''):
        with self.lock:
            self.phase, self.error = phase, error

    def start(self, message, frequency, parity, repeat=False, dx_call="", my_call="", max_attempts=5, auto_seq=False, sent_report="-10", cq_mode=False, unlimited_cq=False):
        if not self.audio or self.audio.dev_out is None or not hasattr(self.audio, 'out'):
            raise ValueError('FT8 TX zahtijeva aktivan --audio-out (USB Audio CODEC)')
        if not self.generator.is_file():
            raise ValueError('Nedostaje gen_ft8.exe uz ICweb Python datoteku')
        if not self.radio.ser:
            raise ValueError('CI-V serijski port nije povezan')
        if self.radio.state.get('ptt') or self.app['ptt_runtime']['ptt_owner'] is not None or self.app['ptt_runtime'].get('ft4_ptt_active') or self.app.get('ft4_tx').status()['phase'] in FT4ManualTX.ACTIVE:
            raise ValueError('PTT ili FT4 TX je vec aktivan')
        if self.radio.state.get('mode') != 'USB':
            raise ValueError('Prije FT8 predaje postavi radio u USB mod')
        if not re.fullmatch(r'[A-Z0-9/ +\-]{3,37}', message):
            raise ValueError('Neispravna FT8 poruka')
        if not (200 <= frequency <= 2900):
            raise ValueError('Audio frekvencija mora biti 200–2900 Hz')
        if not re.fullmatch(r'[+-][0-9]{1,2}', str(sent_report).strip()):
            raise ValueError('Poslani FT8 raport mora biti npr. -10 ili +03')
        if not (1 <= max_attempts <= 50 or (cq_mode and max_attempts == 0)):
            raise ValueError('Broj TX poziva mora biti od 1 do 50')
        if parity not in ('even', 'odd'):
            raise ValueError('Odaberi parnu ili neparnu UTC periodu')
        with self.lock:
            if self.phase not in ('idle', 'done', 'stopped', 'error', 'completed'):
                raise ValueError('FT8 TX je vec pripremljen ili aktivan')
            self.cancel = threading.Event()
            self.message, self.frequency, self.error = message, frequency, ''
            self.repeat = bool(repeat)
            self.dx_call = str(dx_call).upper()
            self.my_call = str(my_call).upper()
            self.attempts = 0
            self.max_attempts = (int(max_attempts) or 5) if repeat else 1
            self.unlimited_cq = bool(cq_mode and (unlimited_cq or max_attempts == 0))
            self.started_at = time.time()
            self.calling_dx = bool(not cq_mode and dx_call and auto_seq and repeat)
            self.first_call_slot = None
            self.auto_seq = bool(auto_seq and repeat)
            self.step = 0
            self.sent_report = str(sent_report).strip()
            # Rucno odabrana poruka mora biti pocetni korak AUTO SEQ-a.
            # Ne vracaj je na CALL ako je operator odabrao REPORT/RR73/73.
            if self.auto_seq and self.dx_call and self.my_call and not cq_mode:
                prefix = self.dx_call + ' ' + self.my_call + ' '
                if message.startswith(prefix):
                    payload = message[len(prefix):].strip()
                    if payload == self.sent_report:
                        self.step = 1
                    elif payload == 'R' + self.sent_report:
                        self.step = 2
                    elif payload == 'RR73':
                        self.step = 3
                    elif payload == '73':
                        self.step = 4
            self.last_rx = ''
            self.last_rx_period = ''
            self.rx_report = ''
            self.sent_report = str(sent_report).strip()
            self.last_processed = ''
            self.completed = False
            self.cq_mode = bool(cq_mode)
            self.phase, self.slot = 'generating', None
            self.thread = threading.Thread(target=self._run, args=(message, frequency, parity, self.cancel), daemon=True)
            self.thread.start()

    def stop(self):
        self.cancel.set()
        with self.lock:
            self.repeat = False
        if self.audio:
            self.audio.ft8_stop()
        # Ako je FT8 preuzeo PTT, obavezno ga vrati u RX.
        if self.app['ptt_runtime'].get('ft8_ptt_active'):
            self._release_ft8_ptt()
        self._set('stopped')

    def _release_ft8_ptt(self):
        """Best-effort FT8 TX release, including lost CI-V frames.

        The radio's local PTT state is optimistic, so it is not an ACK.
        Keep this routine short and do not run it during an unrelated TX.
        """
        self.app['ptt_runtime']['ft8_ptt_active'] = False
        # Stop FT8 audio before releasing the radio.
        if self.audio:
            self.audio.ft8_stop()
        for attempt in range(3):
            if self.app['ptt_runtime'].get('ft8_ptt_active') or self.app['ptt_runtime'].get('ptt_owner') is not None:
                break  # A different TX has taken ownership.
            self.radio.apply('ptt', 0)
            # Request actual radio TX/RX status; never trust local cached 0.
            self.radio.send(b'\x1C\x00')
            if attempt < 2:
                time.sleep(0.12)

    def _rx_events(self):
        """Only directed DX->ME messages, not old slots or CQ traffic."""
        cap = self.app.get('ft8_capture')
        if cap is None or not self.dx_call or not self.my_call:
            return []
        with cap.status_lock:
            msgs = list(cap.status.get('messages', []))
        events = []
        for m in msgs:
            try:
                stamp = datetime.datetime.strptime(m['period'], '%Y%m%d_%H%M%S').replace(tzinfo=datetime.timezone.utc).timestamp()
            except (KeyError, ValueError):
                continue
            if stamp + 15 < self.started_at:
                continue
            words = m.get('text', '').upper().split()
            if len(words) < 3 or words[0] != self.my_call or words[1] != self.dx_call:
                continue
            payload = words[2]
            kind = None
            if payload in ('RR73', '73', 'RRR'):
                kind = 'final'
            elif re.fullmatch(r'R[+-]?[0-9]{1,2}', payload):
                kind = 'rreport'
            elif re.fullmatch(r'[+-][0-9]{1,2}', payload):
                kind = 'report'
            elif re.fullmatch(r'[A-R]{2}[0-9]{2}(?:[A-X]{2})?', payload):
                kind = 'grid'
            if kind:
                events.append((stamp, m.get('text', ''), m.get('period', ''), kind, payload))
        return sorted(events, key=lambda e: e[0])

    def _cq_replies(self):
        """New directed replies to our CQ; never match CQ or our own transmissions."""
        cap = self.app.get('ft8_capture')
        if cap is None or not self.my_call:
            return []
        with cap.status_lock:
            msgs = list(cap.status.get('messages', []))
        events = []
        for m in msgs:
            try:
                stamp = datetime.datetime.strptime(m['period'], '%Y%m%d_%H%M%S').replace(tzinfo=datetime.timezone.utc).timestamp()
            except (KeyError, ValueError):
                continue
            if stamp + 15 < self.started_at:
                continue
            words = m.get('text', '').upper().split()
            if len(words) < 3 or words[0] != self.my_call:
                continue
            caller = words[1]
            if caller == self.my_call or not re.fullmatch(r'[A-Z0-9/]{3,15}', caller) or not re.search(r'[0-9]', caller):
                continue
            payload = words[2]
            if not (re.fullmatch(r'[A-R]{2}[0-9]{2}(?:[A-X]{2})?', payload) or
                    re.fullmatch(r'[+-][0-9]{1,2}', payload)):
                continue
            events.append((stamp, m.get('text', ''), m.get('period', ''), caller, payload))
        return sorted(events, key=lambda e: e[0])

    def _dx_busy(self):
        # Only while answering a CQ, before our QSO has progressed.
        if not self.calling_dx or self.step != 0 or self.first_call_slot is None:
            return False
        cap = self.app.get('ft8_capture')
        if cap is None:
            return False
        with cap.status_lock:
            msgs = list(cap.status.get('messages', []))
        fresh = []
        for m in msgs:
            try:
                stamp = datetime.datetime.strptime(m['period'], '%Y%m%d_%H%M%S').replace(tzinfo=datetime.timezone.utc).timestamp()
            except (KeyError, ValueError):
                continue
            delta = stamp - self.first_call_slot
            if delta < 15 or round(delta / 15) % 2 != 1:
                continue
            words = m.get('text', '').upper().split()
            if len(words) < 3 or words[1] != self.dx_call:
                continue
            if not re.fullmatch(r'[A-Z0-9/]{3,15}', words[0]) or not re.search(r'[0-9]', words[0]):
                continue
            if not re.fullmatch(r'(?:R?[+-][0-9]{1,2}|RR73|RRR|73|[A-R]{2}[0-9]{2}(?:[A-X]{2})?)', words[2]):
                continue
            fresh.append((stamp, words[0], m.get('text', '')))
        if not fresh:
            return False
        latest = max(x[0] for x in fresh)
        if any(x[1] == self.my_call for x in fresh if x[0] == latest):
            return False
        text = next(x[2] for x in fresh if x[0] == latest)
        with self.lock:
            self.repeat = False
            self.last_rx = text
        self.cancel.set()
        self._set('stopped', 'DX answered another station: ' + text)
        return True

    def _process_rx(self):
        """Advance QSO only on fresh messages; never step backwards."""
        if not self.auto_seq:
            return
        if self._dx_busy():
            return
        if self.cq_mode and not self.dx_call:
            for stamp, text, period, caller, payload in self._cq_replies():
                with self.lock:
                    if self.attempts == 0 or self.dx_call or stamp < self.started_at - 15:
                        continue
                    self.dx_call = caller
                    self.cq_mode = False
                    self.step = 1  # After CQ, reply with report, not another CQ.
                    self.last_rx = text
                    self.last_rx_period = period
                    self.last_processed = period + '|' + text
                    self.attempts = 0
                    if re.fullmatch(r'[+-][0-9]{1,2}', payload):
                        self.rx_report = payload
                    break
        for stamp, text, period, kind, payload in self._rx_events():
            key = period + '|' + text
            with self.lock:
                if key == self.last_processed or stamp < self.started_at - 15:
                    continue
                if self.last_rx_period and period < self.last_rx_period:
                    continue
                # Only react to a received report after at least one CALL TX.
                if self.attempts == 0:
                    continue
                if kind == 'grid' and self.step == 0:
                    # DX sent grid, still need a report: send our report.
                    next_step = 1
                elif kind == 'report' and self.step <= 1:
                    next_step = 2
                    self.rx_report = payload
                elif kind == 'rreport' and self.step <= 2:
                    next_step = 3
                    self.rx_report = payload[1:]
                elif kind == 'final' and self.step >= 2:
                    next_step = 4
                else:
                    continue
                if next_step <= self.step:
                    self.last_processed = key
                    continue  # repeated reply is not QSO progress
                self.step = next_step
                self.last_rx = text
                self.last_rx_period = period
                self.last_processed = key
                self.attempts = 0  # max attempts is per message, not whole QSO
                if next_step == 4:
                    self.completed = True

    def _step_message(self):
        prefix = self.dx_call + ' ' + self.my_call
        if self.step == 0:
            return self.message
        if self.step == 1:
            return prefix + ' ' + self.sent_report
        if self.step == 2:
            return prefix + ' R' + self.sent_report
        if self.step == 3:
            return prefix + ' RR73'
        return prefix + ' 73'

    def _run(self, message, frequency, parity, cancel):
        ptt_owned = False
        try:
            env = os.environ.copy()
            ucrt = Path(r'C:\msys64\ucrt64\bin')
            if ucrt.is_dir():
                env['PATH'] = str(ucrt) + os.pathsep + env.get('PATH', '')
            def generate_audio(tx_message):
                with tempfile.TemporaryDirectory(prefix='icweb_ft8_') as folder:
                    wav_path = Path(folder) / 'tx.wav'
                    r = subprocess.run([str(self.generator), tx_message, str(wav_path), str(frequency)],
                                       env=env, capture_output=True, text=True, timeout=8,
                                       creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
                    if r.returncode or not wav_path.exists():
                        raise RuntimeError('FT8 generator: ' + (r.stderr or r.stdout)[-250:])
                    with wave.open(str(wav_path), 'rb') as w:
                        if w.getframerate() != 12000 or w.getnchannels() != 1 or w.getsampwidth() != 2:
                            raise ValueError('Nepodrzani FT8 WAV format')
                        samples = np.frombuffer(w.readframes(w.getnframes()), dtype='<i2').astype(np.float32) / 32768.0
                # Generator stavlja ~1.18 s tisine prije 12.64 s signala.
                # Uklanjamo samo pocetnu tisinu, a signal pustamo ~0.15 s nakon granice slota.
                nonzero = np.flatnonzero(np.abs(samples) > 0.0001)
                if len(nonzero) == 0:
                    raise ValueError('FT8 generator je proizveo tisinu')
                start = max(0, int(nonzero[0]) - 48)
                end = min(len(samples), int(nonzero[-1]) + 49)
                samples = samples[start:end]
                if not 12.4 <= len(samples) / 12000 <= 12.8:
                    raise ValueError('Neocekivano trajanje FT8 signala')
                # Linearna interpolacija 12k -> 48k (tocno 4x).
                xp = np.arange(len(samples), dtype=np.float64)
                audio48 = np.interp(np.arange(len(samples)*4, dtype=np.float64)/4, xp, samples).astype(np.float32)
                audio48 *= 0.35  # Konzervativna pocetna razina za USB CODEC; provjeriti ALC.
                return audio48
            if cancel.is_set(): return
            cached_message = None
            audio48 = None
            while not cancel.is_set():
                self._process_rx()
                if cancel.is_set(): return
                with self.lock:
                    step = self.step
                    completed = self.completed
                if self.repeat and not self.auto_seq and self._rx_events():
                    self._set('answered')
                    break
                tx_message = self._step_message() if self.auto_seq else message
                if tx_message != cached_message:
                    audio48 = generate_audio(tx_message)
                    cached_message = tx_message
                    with self.lock:
                        self.message = tx_message
                # Brzi odgovor: ako je odabrani TX slot vec poceo,
                # preskoci protekli dio valnog oblika (ne ubrzavaj preostale simbole).
                # U slucaju velikog kasnjenja ne salji neupotrebljiv krnji paket.
                desired = 0 if parity == 'even' else 1
                max_late = 4.0  # sekunde nakon pocetka TX slota
                ptt_lead = 0.12
                now = time.time()
                current_slot = int(now // 15)
                # CQ uvijek pocinje u NOVOJ UTC periodi. Nikada ne ulazi
                # naknadno u tekucu periodu (brzi late-TX ostaje za QSO odgovor).
                cq_initial = self.cq_mode and not self.dx_call
                if (not cq_initial and self.attempts == 0 and
                        current_slot % 2 == desired and
                        (now - current_slot * 15) <= max_late):
                    slot = current_slot
                else:
                    slot = current_slot + 1
                    while slot % 2 != desired:
                        slot += 1
                target = slot * 15
                with self.lock:
                    self.slot = datetime.datetime.fromtimestamp(target, datetime.timezone.utc).strftime('%H:%M:%S')
                self._set('waiting' if target > now + 0.4 else 'ptt')
                if target > now + 0.4:
                    while time.time() < target - 0.35:
                        if cancel.wait(min(0.05, max(0.001, target - 0.35 - time.time()))):
                            return
                        self._process_rx()
                        if cancel.is_set(): return
                        if self.repeat and not self.auto_seq and self._rx_events():
                            self._set('answered')
                            return
                if cancel.is_set(): return
                self._process_rx()
                if cancel.is_set(): return
                if self.attempts >= self.max_attempts and not (self.cq_mode and self.unlimited_cq):
                    self._set('done', 'TX attempts limit reached; no QSO progress')
                    break
                next_message = self._step_message() if self.auto_seq else message
                if next_message != cached_message:
                    audio48 = generate_audio(next_message)
                    cached_message = next_message
                    with self.lock:
                        self.message = next_message
                # Ako priprema ili dekodiranje zakasni, CQ ne smije krenuti
                # s odrezanim pocetkom. Pricekaj sljedecu odgovarajucu periodu.
                if cq_initial and time.time() > target - 0.20:
                    continue
                if self.app['ptt_runtime']['ptt_owner'] is not None or self.app['ptt_runtime'].get('ft4_ptt_active') or self.app['ft4_tx'].status()['phase'] in FT4ManualTX.ACTIVE or self.radio.state.get('ptt') or self.radio.state.get('mode') != 'USB':
                    raise RuntimeError('Radio nije slobodan za FT8 TX')
                self.app['ptt_runtime']['ft8_ptt_active'] = True
                ptt_owned = True
                if self.radio.model == 'FT-991A':
                    self.radio.ssb_ptt(True, digital=True)
                else:
                    self.radio.apply('ptt', 1)
                self._set('ptt')
                # Nominalni pocetak GFSK audija je 0.15 s nakon UTC granice.
                # Ako je PTT aktiviran kasno, preskoci tocno toliko uzoraka.
                audio_start_utc = target + 0.15
                play_at = max(audio_start_utc, time.time() + ptt_lead)
                # Ako PTT ukljucivanje zakasni, odustani od te CQ periode.
                # Ne emitirati krnji CQ koji ostale stanice ne mogu dekodirati.
                if cq_initial and play_at > audio_start_utc + 0.06:
                    self._release_ft8_ptt()
                    ptt_owned = False
                    continue
                while time.time() < play_at:
                    if cancel.wait(min(0.005, max(0.001, play_at - time.time()))):
                        return
                if cancel.is_set(): return
                # Ponovno procitaj sat neposredno prije pocetka reprodukcije.
                skipped = max(0, int(round((time.time() - audio_start_utc) * 48000)))
                if cq_initial and skipped > 2880:  # 60 ms; nikad ne rezati CQ pocetak
                    self._release_ft8_ptt()
                    ptt_owned = False
                    continue
                if skipped >= len(audio48):
                    raise RuntimeError('FT8 signal je vec zavrsio; preskocena TX perioda')
                if time.time() - target > max_late + 0.5:
                    raise RuntimeError('Preveliko kasnjenje FT8 TX-a; cekaj sljedecu periodu')
                self._process_rx()
                if cancel.is_set(): return
                if self.calling_dx and self.first_call_slot is None:
                    self.first_call_slot = target
                self.audio.ft8_start(audio48[skipped:])
                # Remember initial sample trim for correct late splice alignment.
                self._ft4_initial_skip = skipped
                with self.lock:
                    self.attempts += 1
                self._set('transmitting')
                deadline = time.monotonic() + 13.3
                active_message = cached_message
                # Ako dekoder dovrsi RX nakon pocetka TX-a, zamijeni preostali
                # audio novom porukom na istoj vremenskoj poziciji FT8 slota.
                # FT8 simbol traje 0.160 s (1920 uzoraka na 12 kHz).
                # Ne pocinjemo novu poruku od prvog simbola.
                while not self.audio.ft8_done.wait(0.025):
                    if cancel.is_set(): return
                    if time.monotonic() > deadline:
                        raise RuntimeError('FT8 audio timeout')
                    if not self.auto_seq:
                        continue
                    self._process_rx()
                    if cancel.is_set(): return
                    replacement_message = self._step_message()
                    if replacement_message == active_message:
                        continue
                    elapsed = time.time() - audio_start_utc
                    # WSJT-X-style early message switch: only within first 2 s.
                    # A later switch mixes too many symbols from two codewords;
                    # keep the newly selected message for the next TX slot.
                    if elapsed < 0 or elapsed > 2.0:
                        continue
                    new_wave = generate_audio(replacement_message)
                    # Generiranje moze potrajati: nemoj prebaciti nakon 2 s.
                    if time.time() - audio_start_utc > 2.0:
                        continue
                    # Pocni na sljedecoj granici simbola (uz mali safety margin).
                    # Bez ovoga bi presjekli GFSK simbol usred trajanja.
                    symbol_samples = 7680  # 0.160 s * 48000 Hz
                    offset = ((max(0, int((time.time() - audio_start_utc)*48000))
                               + 960 + symbol_samples - 1) // symbol_samples) * symbol_samples
                    if offset < len(new_wave):
                        switch_time = audio_start_utc + offset / 48000.0
                        # Stari audio nastavlja do granice sljedeceg simbola.
                        while time.time() < switch_time:
                            if cancel.wait(min(0.005, max(0.001, switch_time-time.time()))):
                                return
                        # U meduvremenu se moglo zakasniti za granicu simbola;
                        # azuriraj offset kako se ne bi emitirao stari segment.
                        offset = ((max(0, int((time.time()-audio_start_utc)*48000))
                                   + symbol_samples - 1)//symbol_samples)*symbol_samples
                        if time.time() - audio_start_utc <= 2.0 and self.audio.ft8_replace_at_offset(new_wave, offset):
                            active_message = replacement_message
                            cached_message = replacement_message
                            audio48 = new_wave
                            with self.lock:
                                self.message = replacement_message
                            self._set('transmitting')
                if cancel.is_set(): return
                self.audio.ft8_stop()
                if ptt_owned:
                    self._release_ft8_ptt()
                    ptt_owned = False
                if (self.auto_seq and self.completed) or not self.repeat:
                    self._set('completed' if self.auto_seq and self.completed else 'done')
                    break
                # Prijem i dekodiranje odgovora prije sljedeceg slota.
                self._set('repeat_wait')
        except Exception as exc:
            if not cancel.is_set(): self._set('error', str(exc))
        finally:
            if self.audio: self.audio.ft8_stop()
            if ptt_owned:
                self._release_ft8_ptt()



def ft4_period_timestamp(period):
    base = datetime.datetime.strptime(period[:15], '%Y%m%d_%H%M%S').replace(tzinfo=datetime.timezone.utc).timestamp()
    return base + (0.5 if period.endswith('_5') else 0.0)

class FT4AutoTX:
    ACTIVE = ('generating','waiting','ptt','transmitting','repeat_wait')
    """FT4 TX s ponavljanjem i opcijskim AUTO SEQ po dekodiranim DX porukama."""
    def __init__(self, radio, audio, app):
        self.radio, self.audio, self.app = radio, audio, app
        self.lock = threading.Lock()
        self.cancel = threading.Event()
        self.phase = 'idle'
        self.message = ''
        self.error = ''
        self.slot = None
        self.frequency = 1500
        self.thread = None
        self.generator = Path(__file__).with_name('gen_ft8.exe')
        self.repeat = False
        self.dx_call = ''
        self.my_call = ''
        self.attempts = 0
        self.max_attempts = 5
        self.started_at = 0.0
        self.auto_seq = False
        self.step = 0
        self.last_rx = ''
        self.last_rx_period = ''
        self.rx_report = ''
        self.sent_report = '-10'
        self.last_processed = ''
        self.completed = False
        self.cq_mode = False

    def status(self):
        with self.lock:
            return {'phase': self.phase, 'message': self.message, 'error': self.error,
                    'slot': self.slot, 'frequency': self.frequency,
                    'generator': self.generator.is_file(), 'repeat': self.repeat,
                    'attempts': self.attempts, 'max_attempts': self.max_attempts, 'dx_call': self.dx_call,
                    'auto_seq': self.auto_seq, 'step': self.step, 'last_rx': self.last_rx,
                    'last_rx_period': self.last_rx_period, 'rx_report': self.rx_report,
                    'sent_report': self.sent_report, 'completed': self.completed, 'cq_mode': self.cq_mode}

    def _set(self, phase, error=''):
        with self.lock:
            self.phase, self.error = phase, error

    def start(self, message, frequency, parity, repeat=False, dx_call="", my_call="", max_attempts=5, auto_seq=False, sent_report="-10", cq_mode=False, unlimited_cq=False):
        if not self.audio or self.audio.dev_out is None or not hasattr(self.audio, 'out'):
            raise ValueError('FT4 TX zahtijeva aktivan --audio-out (USB Audio CODEC)')
        if not self.generator.is_file():
            raise ValueError('Nedostaje gen_ft8.exe s podrskom za -ft4 uz ICweb Python datoteku')
        if not self.radio.ser:
            raise ValueError('CI-V serijski port nije povezan')
        if self.radio.state.get('ptt') or self.app['ptt_runtime']['ptt_owner'] is not None or self.app['ptt_runtime'].get('ft8_ptt_active') or self.app['ft8_tx'].status()['phase'] in ('generating','waiting','ptt','transmitting','repeat_wait'):
            raise ValueError('PTT ili FT4 TX je vec aktivan')
        if self.radio.state.get('mode') != 'USB':
            raise ValueError('Prije FT4 predaje postavi radio u USB mod')
        if not re.fullmatch(r'[A-Z0-9/ +\-]{3,37}', message):
            raise ValueError('Neispravna FT4 poruka')
        if not (200 <= frequency <= 2900):
            raise ValueError('Audio frekvencija mora biti 200–2900 Hz')
        if not re.fullmatch(r'[+-][0-9]{1,2}', str(sent_report).strip()):
            raise ValueError('Poslani FT4 raport mora biti npr. -10 ili +03')
        if not (1 <= max_attempts <= 50 or (cq_mode and max_attempts == 0)):
            raise ValueError('Broj TX poziva mora biti od 1 do 50')
        if parity not in ('even', 'odd'):
            raise ValueError('Odaberi parnu ili neparnu UTC periodu')
        with self.lock:
            if self.phase not in ('idle', 'done', 'stopped', 'error', 'completed'):
                raise ValueError('FT4 TX je vec pripremljen ili aktivan')
            self.cancel = threading.Event()
            self.message, self.frequency, self.error = message, frequency, ''
            self.repeat = bool(repeat)
            self.dx_call = str(dx_call).upper()
            self.my_call = str(my_call).upper()
            self.attempts = 0
            self.max_attempts = (int(max_attempts) or 5) if repeat else 1
            self.unlimited_cq = bool(cq_mode and (unlimited_cq or max_attempts == 0))
            self.started_at = time.time()
            self.calling_dx = bool(not cq_mode and dx_call and auto_seq and repeat)
            self.first_call_slot = None
            self.auto_seq = bool(auto_seq and repeat)
            self.step = 0
            self.sent_report = str(sent_report).strip()
            # Rucno odabrana poruka mora biti pocetni korak AUTO SEQ-a.
            # Ne vracaj je na CALL ako je operator odabrao REPORT/RR73/73.
            if self.auto_seq and self.dx_call and self.my_call and not cq_mode:
                prefix = self.dx_call + ' ' + self.my_call + ' '
                if message.startswith(prefix):
                    payload = message[len(prefix):].strip()
                    if payload == self.sent_report:
                        self.step = 1
                    elif payload == 'R' + self.sent_report:
                        self.step = 2
                    elif payload == 'RR73':
                        self.step = 3
                    elif payload == '73':
                        self.step = 4
            self.last_rx = ''
            self.last_rx_period = ''
            self.rx_report = ''
            self.sent_report = str(sent_report).strip()
            self.last_processed = ''
            self.completed = False
            self.cq_mode = bool(cq_mode)
            self.phase, self.slot = 'generating', None
            self.thread = threading.Thread(target=self._run, args=(message, frequency, parity, self.cancel), daemon=True)
            self.thread.start()

    def stop(self):
        self.cancel.set()
        with self.lock:
            self.repeat = False
        if self.audio and self.app['ptt_runtime'].get('ft4_ptt_active'):
            self.audio.ft8_stop()
        # Ako je FT4 preuzeo PTT, obavezno ga vrati u RX.
        if self.app['ptt_runtime'].get('ft4_ptt_active'):
            self._release_ft4_ptt()
        self._set('stopped')

    def _release_ft4_ptt(self):
        """Best-effort FT4 TX release, including lost CI-V frames.

        The radio's local PTT state is optimistic, so it is not an ACK.
        Keep this routine short and do not run it during an unrelated TX.
        """
        self.app['ptt_runtime']['ft4_ptt_active'] = False
        # Stop FT4 audio before releasing the radio.
        if self.audio:
            self.audio.ft8_stop()
        for attempt in range(3):
            if self.app['ptt_runtime'].get('ft8_ptt_active') or self.app['ptt_runtime'].get('ptt_owner') is not None:
                break  # A different TX has taken ownership.
            self.radio.apply('ptt', 0)
            # Request actual radio TX/RX status; never trust local cached 0.
            self.radio.send(b'\x1C\x00')
            if attempt < 2:
                time.sleep(0.12)

    def _rx_events(self):
        """Only directed DX->ME messages, not old slots or CQ traffic."""
        cap = self.app.get('ft4_capture')
        if cap is None or not self.dx_call or not self.my_call:
            return []
        with cap.status_lock:
            msgs = list(cap.status.get('messages', []))
        events = []
        for m in msgs:
            try:
                stamp = ft4_period_timestamp(m['period'])
            except (KeyError, ValueError):
                continue
            if stamp + 7.5 < self.started_at:
                continue
            words = m.get('text', '').upper().split()
            if len(words) < 3 or words[0] != self.my_call or words[1] != self.dx_call:
                continue
            payload = words[2]
            kind = None
            if payload in ('RR73', '73', 'RRR'):
                kind = 'final'
            elif re.fullmatch(r'R[+-]?[0-9]{1,2}', payload):
                kind = 'rreport'
            elif re.fullmatch(r'[+-][0-9]{1,2}', payload):
                kind = 'report'
            elif re.fullmatch(r'[A-R]{2}[0-9]{2}(?:[A-X]{2})?', payload):
                kind = 'grid'
            if kind:
                events.append((stamp, m.get('text', ''), m.get('period', ''), kind, payload))
        return sorted(events, key=lambda e: e[0])

    def _cq_replies(self):
        """New directed replies to our CQ; never match CQ or our own transmissions."""
        cap = self.app.get('ft4_capture')
        if cap is None or not self.my_call:
            return []
        with cap.status_lock:
            msgs = list(cap.status.get('messages', []))
        events = []
        for m in msgs:
            try:
                stamp = ft4_period_timestamp(m['period'])
            except (KeyError, ValueError):
                continue
            if stamp + 7.5 < self.started_at:
                continue
            words = m.get('text', '').upper().split()
            if len(words) < 3 or words[0] != self.my_call:
                continue
            caller = words[1]
            if caller == self.my_call or not re.fullmatch(r'[A-Z0-9/]{3,15}', caller) or not re.search(r'[0-9]', caller):
                continue
            payload = words[2]
            if not (re.fullmatch(r'[A-R]{2}[0-9]{2}(?:[A-X]{2})?', payload) or
                    re.fullmatch(r'[+-][0-9]{1,2}', payload)):
                continue
            events.append((stamp, m.get('text', ''), m.get('period', ''), caller, payload))
        return sorted(events, key=lambda e: e[0])

    def _dx_busy(self):
        # Only while answering a CQ, before our QSO has progressed.
        if not self.calling_dx or self.step != 0 or self.first_call_slot is None:
            return False
        cap = self.app.get('ft4_capture')
        if cap is None:
            return False
        with cap.status_lock:
            msgs = list(cap.status.get('messages', []))
        fresh = []
        for m in msgs:
            try:
                stamp = ft4_period_timestamp(m['period'])
            except (KeyError, ValueError):
                continue
            delta = stamp - self.first_call_slot
            if delta < 7.5 or round(delta / 7.5) % 2 != 1:
                continue
            words = m.get('text', '').upper().split()
            if len(words) < 3 or words[1] != self.dx_call:
                continue
            if not re.fullmatch(r'[A-Z0-9/]{3,15}', words[0]) or not re.search(r'[0-9]', words[0]):
                continue
            if not re.fullmatch(r'(?:R?[+-][0-9]{1,2}|RR73|RRR|73|[A-R]{2}[0-9]{2}(?:[A-X]{2})?)', words[2]):
                continue
            fresh.append((stamp, words[0], m.get('text', '')))
        if not fresh:
            return False
        latest = max(x[0] for x in fresh)
        if any(x[1] == self.my_call for x in fresh if x[0] == latest):
            return False
        text = next(x[2] for x in fresh if x[0] == latest)
        with self.lock:
            self.repeat = False
            self.last_rx = text
        self.cancel.set()
        self._set('stopped', 'DX answered another station: ' + text)
        return True

    def _process_rx(self):
        """Advance QSO only on fresh messages; never step backwards."""
        if not self.auto_seq:
            return
        if self._dx_busy():
            return
        if self.cq_mode and not self.dx_call:
            for stamp, text, period, caller, payload in self._cq_replies():
                with self.lock:
                    if self.attempts == 0 or self.dx_call or stamp < self.started_at - 7.5:
                        continue
                    self.dx_call = caller
                    self.cq_mode = False
                    self.step = 1  # After CQ, reply with report, not another CQ.
                    self.last_rx = text
                    self.last_rx_period = period
                    self.last_processed = period + '|' + text
                    self.attempts = 0
                    if re.fullmatch(r'[+-][0-9]{1,2}', payload):
                        self.rx_report = payload
                    break
        for stamp, text, period, kind, payload in self._rx_events():
            key = period + '|' + text
            with self.lock:
                if key == self.last_processed or stamp < self.started_at - 7.5:
                    continue
                if self.last_rx_period and period < self.last_rx_period:
                    continue
                # Only react to a received report after at least one CALL TX.
                if self.attempts == 0:
                    continue
                if kind == 'grid' and self.step == 0:
                    # DX sent grid, still need a report: send our report.
                    next_step = 1
                elif kind == 'report' and self.step <= 1:
                    next_step = 2
                    self.rx_report = payload
                elif kind == 'rreport' and self.step <= 2:
                    next_step = 3
                    self.rx_report = payload[1:]
                elif kind == 'final' and self.step >= 2:
                    next_step = 4
                else:
                    continue
                if next_step <= self.step:
                    self.last_processed = key
                    continue  # repeated reply is not QSO progress
                self.step = next_step
                self.last_rx = text
                self.last_rx_period = period
                self.last_processed = key
                self.attempts = 0  # max attempts is per message, not whole QSO
                if next_step == 4:
                    self.completed = True

    def _step_message(self):
        prefix = self.dx_call + ' ' + self.my_call
        if self.step == 0:
            return self.message
        if self.step == 1:
            return prefix + ' ' + self.sent_report
        if self.step == 2:
            return prefix + ' R' + self.sent_report
        if self.step == 3:
            return prefix + ' RR73'
        return prefix + ' 73'

    def _run(self, message, frequency, parity, cancel):
        ptt_owned = False
        try:
            env = os.environ.copy()
            ucrt = Path(r'C:\msys64\ucrt64\bin')
            if ucrt.is_dir():
                env['PATH'] = str(ucrt) + os.pathsep + env.get('PATH', '')
            def generate_audio(tx_message):
                with tempfile.TemporaryDirectory(prefix='icweb_ft4_') as folder:
                    wav_path = Path(folder) / 'tx.wav'
                    r = subprocess.run([str(self.generator), tx_message, str(wav_path), str(frequency), '-ft4'],
                                       env=env, capture_output=True, text=True, timeout=8,
                                       creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
                    if r.returncode or not wav_path.exists():
                        raise RuntimeError('FT4 generator: ' + (r.stderr or r.stdout)[-250:])
                    with wave.open(str(wav_path), 'rb') as w:
                        if w.getframerate() != 12000 or w.getnchannels() != 1 or w.getsampwidth() != 2:
                            raise ValueError('Nepodrzani FT4 WAV format')
                        samples = np.frombuffer(w.readframes(w.getnframes()), dtype='<i2').astype(np.float32) / 32768.0
                # Generator stavlja ~1.18 s tisine prije 12.64 s signala.
                # Uklanjamo samo pocetnu tisinu, a signal pustamo ~0.15 s nakon granice slota.
                nonzero = np.flatnonzero(np.abs(samples) > 0.0001)
                if len(nonzero) == 0:
                    raise ValueError('FT4 generator je proizveo tisinu')
                start = max(0, int(nonzero[0]) - 48)
                end = min(len(samples), int(nonzero[-1]) + 49)
                samples = samples[start:end]
                if not 4.8 <= len(samples) / 12000 <= 5.2:
                    raise ValueError('Neocekivano trajanje FT4 signala')
                # Linearna interpolacija 12k -> 48k (tocno 4x).
                xp = np.arange(len(samples), dtype=np.float64)
                audio48 = np.interp(np.arange(len(samples)*4, dtype=np.float64)/4, xp, samples).astype(np.float32)
                audio48 *= 0.35  # Konzervativna pocetna razina za USB CODEC; provjeriti ALC.
                return audio48
            if cancel.is_set(): return
            cached_message = None
            audio48 = None
            while not cancel.is_set():
                self._process_rx()
                if cancel.is_set(): return
                with self.lock:
                    step = self.step
                    completed = self.completed
                if self.repeat and not self.auto_seq and self._rx_events():
                    self._set('answered')
                    break
                tx_message = self._step_message() if self.auto_seq else message
                if tx_message != cached_message:
                    audio48 = generate_audio(tx_message)
                    cached_message = tx_message
                    with self.lock:
                        self.message = tx_message
                # Brzi odgovor: ako je odabrani TX slot vec poceo,
                # preskoci protekli dio valnog oblika (ne ubrzavaj preostale simbole).
                # U slucaju velikog kasnjenja ne salji neupotrebljiv krnji paket.
                desired = 0 if parity == 'even' else 1
                max_late = 0.0  # sekunde nakon pocetka TX slota
                ptt_lead = 0.12
                now = time.time()
                current_slot = int(now // 7.5)
                # CQ uvijek pocinje u NOVOJ UTC periodi. Nikada ne ulazi
                # naknadno u tekucu periodu (brzi late-TX ostaje za QSO odgovor).
                cq_initial = self.cq_mode and not self.dx_call
                slot = current_slot + 1
                while slot % 2 != desired:
                    slot += 1
                target = slot * 7.5
                with self.lock:
                    self.slot = datetime.datetime.fromtimestamp(target, datetime.timezone.utc).strftime('%H:%M:%S') + ('.5' if slot % 2 else '.0')
                self._set('waiting' if target > now + 0.4 else 'ptt')
                if target > now + 0.4:
                    while time.time() < target - 0.35:
                        if cancel.wait(min(0.05, max(0.001, target - 0.35 - time.time()))):
                            return
                        self._process_rx()
                        if cancel.is_set(): return
                        if self.repeat and not self.auto_seq and self._rx_events():
                            self._set('answered')
                            return
                if cancel.is_set(): return
                # Late decode is allowed to arrive during TX. The ongoing
                # waveform can be experimentally replaced at its current
                # symbol position (not restarted from the beginning).
                self._process_rx()
                if cancel.is_set(): return
                if self.attempts >= self.max_attempts and not (self.cq_mode and self.unlimited_cq):
                    self._set('done', 'TX attempts limit reached; no QSO progress')
                    break
                next_message = self._step_message() if self.auto_seq else message
                if next_message != cached_message:
                    audio48 = generate_audio(next_message)
                    cached_message = next_message
                    with self.lock:
                        self.message = next_message
                # Ako priprema ili dekodiranje zakasni, CQ ne smije krenuti
                # s odrezanim pocetkom. Pricekaj sljedecu odgovarajucu periodu.
                if time.time() > target - 0.20:
                    continue
                if self.app['ptt_runtime']['ptt_owner'] is not None or self.app['ptt_runtime'].get('ft8_ptt_active') or self.app['ft8_tx'].status()['phase'] in ('generating','waiting','ptt','transmitting','repeat_wait') or self.radio.state.get('ptt') or self.radio.state.get('mode') != 'USB':
                    raise RuntimeError('Radio nije slobodan za FT4 TX')
                self.app['ptt_runtime']['ft4_ptt_active'] = True
                ptt_owned = True
                if self.radio.model == 'FT-991A':
                    self.radio.ssb_ptt(True, digital=True)
                else:
                    self.radio.apply('ptt', 1)
                self._set('ptt')
                # Nominalni pocetak GFSK audija je 0.15 s nakon UTC granice.
                # Ako je PTT aktiviran kasno, preskoci tocno toliko uzoraka.
                audio_start_utc = target + 0.15
                play_at = max(audio_start_utc, time.time() + ptt_lead)
                # Ako PTT ukljucivanje zakasni, odustani od te CQ periode.
                # Ne emitirati krnji CQ koji ostale stanice ne mogu dekodirati.
                if play_at > audio_start_utc + 0.06:
                    self._release_ft4_ptt()
                    ptt_owned = False
                    continue
                while time.time() < play_at:
                    if cancel.wait(min(0.005, max(0.001, play_at - time.time()))):
                        return
                if cancel.is_set(): return
                # Ponovno procitaj sat neposredno prije pocetka reprodukcije.
                skipped = max(0, int(round((time.time() - audio_start_utc) * 48000)))
                if skipped > 2880:  # 60 ms; nikad ne rezati CQ pocetak
                    self._release_ft4_ptt()
                    ptt_owned = False
                    continue
                if skipped >= len(audio48):
                    raise RuntimeError('FT4 signal je vec zavrsio; preskocena TX perioda')
                if time.time() - target > 0.5:
                    raise RuntimeError('Preveliko kasnjenje FT4 TX-a; cekaj sljedecu periodu')
                self._process_rx()
                if cancel.is_set(): return
                if self.calling_dx and self.first_call_slot is None:
                    self.first_call_slot = target
                self.audio.ft8_start(audio48[skipped:])
                with self.lock:
                    self.attempts += 1
                self._set('transmitting')
                deadline = time.monotonic() + 5.8
                active_message = cached_message
                # FT4: obrada zakasnjelog RX-a smije promijeniti SAMO iducu
                # TX poruku. Aktivni 5.04 s audio i PTT ne smiju se dirati.
                # FT4 CRC/LDPC ne dopusta pouzdano spajanje dviju poruka.
                queued_message = None
                while not self.audio.ft8_done.wait(0.010):
                    if cancel.is_set(): return
                    if time.monotonic() > deadline:
                        raise RuntimeError('FT4 audio timeout')
                    if self.auto_seq:
                        self._process_rx()
                        if cancel.is_set(): return
                        updated = self._step_message()
                        if updated != active_message and updated != queued_message:
                            queued_message = updated
                            print('[FT4 AUTO] LATE RX: current TX kept intact; next TX:',
                                  updated, flush=True)
                # Nakon punog audio okvira uobicajeno se oslobadja PTT.
                # Sljedeca iteracija iznova cita QSO korak i generira poruku.
                if cancel.is_set(): return
                self.audio.ft8_stop()
                if ptt_owned:
                    self._release_ft4_ptt()
                    ptt_owned = False
                if (self.auto_seq and self.completed) or not self.repeat:
                    self._set('completed' if self.auto_seq and self.completed else 'done')
                    break
                # Prijem i dekodiranje odgovora prije sljedeceg slota.
                self._set('repeat_wait')
        except Exception as exc:
            if not cancel.is_set(): self._set('error', str(exc))
        finally:
            if ptt_owned and self.audio: self.audio.ft8_stop()
            if ptt_owned:
                self._release_ft4_ptt()



FT4ManualTX = FT4AutoTX


FT8_PAGE = r'''<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>ICweb FT8 RX</title>
<style>body{font:14px system-ui;background:#10141a;color:#e6edf3;max-width:980px;margin:18px auto;padding:12px}
h2{color:#f5a524}.panel{background:#1a212b;border-radius:10px;padding:14px;margin:10px 0}
strong{color:#a7d8ff}code{overflow-wrap:anywhere}a{color:#8fc9ff}table{border-collapse:collapse;width:100%}
th,td{padding:7px 9px;text-align:left;border-bottom:1px solid #384250}th{color:#f5a524}
tr:nth-child(even){background:#222b36}label{cursor:pointer}
tr.period-separator td{background:#26384a!important;color:#f5a524;font-weight:700;border-top:2px solid #f5a524;border-bottom:1px solid #526779;padding:7px 10px;letter-spacing:.3px}
tr.period-separator:first-child td{border-top:2px solid #f5a524}tr.station-row{cursor:pointer}tr.station-row:hover{background:#36516b!important}tr.station-selected{outline:2px solid #e8c35b;outline-offset:-2px}tr.cq-new{background:#174c31!important;color:#c9ffdc}tr.cq-worked{background:#65282c!important;color:#ffd4d4}tr.cq-new:hover{background:#246943!important}tr.cq-worked:hover{background:#85343a!important}.rx-focus{background:#253b32;border:2px solid #e8c35b;border-radius:8px;padding:12px;margin:12px 0}.rx-focus #focusedRx{font:700 19px Consolas,monospace;color:#ffde7b;margin:8px 0}.rx-focus small{color:#b9c7d6}tr.dx-answer{background:#71531c!important;color:#ffe5a0;font-weight:700}.qso-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px}.qso-grid input{width:100%;box-sizing:border-box;background:#10141a;color:#e6edf3;border:1px solid #526779;border-radius:5px;padding:8px}.qso-actions{margin-top:12px;display:flex;gap:8px;flex-wrap:wrap}.qso-actions button{background:#315779;border:1px solid #5d7b99;color:white;border-radius:6px;padding:8px 12px;cursor:pointer}.qso-actions button:hover{background:#44769e}.qso-messages{font-family:Consolas,monospace;white-space:pre-wrap;line-height:1.8;color:#cde7cf}.qso-note{color:#aebbc9;font-size:12px}.tx-option{display:block;padding:5px;border-bottom:1px solid #384250;cursor:pointer}.tx-option:hover{background:#2c4054}.tx-option input{margin-right:10px}select{background:#10141a;color:#e6edf3;padding:6px}
/* Compact FT8 layout: presentation only, no TX/RX logic changes */
*{box-sizing:border-box}
body{max-width:750px;width:100%;margin:0 auto;padding:8px 10px;font-size:12px}
body>h2{font-size:17px;margin:2px 0 5px}
#error:empty{display:none}#error{margin:3px 0}
h2{font-size:15px;margin:0 0 7px}h3{font-size:13px;margin:7px 0 4px}
.panel{padding:9px 11px;margin:6px 0;border-radius:7px}
.qso-grid{grid-template-columns:repeat(6,minmax(0,1fr));gap:4px}
.qso-grid label{font-size:10px;color:#b9c8d7;min-width:0;white-space:nowrap}
.qso-grid input{display:block;margin-top:2px;padding:3px 4px;height:25px;font-size:11px;min-width:0}
.qso-note{font-size:11px;margin:5px 0;line-height:1.3}
.qso-actions{margin-top:6px;gap:6px;align-items:center}
.qso-actions button{padding:5px 9px;font-size:12px}
.qso-actions input,.qso-actions select{font-size:12px}
.rx-focus{padding:6px 9px;margin:5px 0;border-width:1px;border-radius:6px}
.rx-focus strong{font-size:11px}
.rx-focus #focusedRx{font-size:16px;margin:3px 0}
.rx-focus #activeTx{font-size:16px!important;margin:3px 0!important}
.rx-focus small{font-size:10px}
.qso-messages{font-size:12px;line-height:1.3;max-height:120px;overflow:auto}
.tx-option{padding:2px 3px}
#qsoPanel:not([hidden]){display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:5px 12px;align-items:start}
#qsoPanel>h2,#qsoPanel>.qso-grid:first-of-type,#qsoPanel>#qsoInfo,#qsoPanel>.qso-actions:first-of-type,#qsoPanel>.qso-grid:nth-of-type(2),#qsoPanel>.qso-actions:last-of-type,#qsoPanel>.qso-note:last-child{grid-column:1/-1}
#qsoPanel>.rx-focus{grid-row:auto}
#qsoPanel>h3{grid-column:1/-1;margin:1px 0 0}
#qsoPanel>.qso-messages{grid-column:1/-1}
.panel table{font-size:12px;width:100%}
th,td{padding:4px 7px;line-height:1.25}
tr.period-separator td{padding:4px 7px}
/* FT8 poruke lijevo, AUTO SEQ kontrole desno: vise mjesta za RX tablicu. */
#qsoPanel>.ft8-bottom-row{grid-column:1/-1;display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:12px;align-items:start}
.ft8-message-side,.ft8-controls-side{min-width:0}
.ft8-message-side h3{margin:1px 0 4px}
.ft8-message-side .qso-messages{max-height:none;min-height:132px;overflow:visible;line-height:1.35}
.ft8-controls-side .qso-actions{margin-top:0;align-items:center}
.ft8-controls-side .qso-actions label{display:inline-flex;align-items:center;gap:4px}
@media(max-width:540px){#qsoPanel>.ft8-bottom-row{grid-template-columns:1fr;gap:6px}.ft8-message-side .qso-messages{min-height:0}}
.ft8-band-shortcuts{margin-top:10px;padding-top:8px;border-top:1px solid #465466}.ft8-band-shortcuts strong{font-size:11px;color:#b9c8d7}.ft8-band-buttons{display:flex;flex-wrap:wrap;gap:4px;margin-top:5px}.ft8-band-buttons button{padding:5px 7px;font:600 11px Consolas,monospace;background:#29425a;border:1px solid #536d84;border-radius:5px}.ft8-band-buttons button.active{background:#216f52;border-color:#66d39c}.ft8-band-buttons button:disabled{opacity:.45;cursor:not-allowed}.ft8-band-row{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-top:5px}.ft8-band-row .ft8-band-buttons{margin-top:0;align-items:center;width:100%}.ft8-band-shortcuts small{display:block;margin-top:0;margin-left:8px;color:#66d39c;font-size:13px;font-weight:bold;white-space:nowrap}
/* Zakljucaj FT8 stranicu: samo prijemna tablica smije se pomicati. */
html{height:100%;overflow:hidden}
body{height:100vh;height:100dvh;overflow:hidden;display:flex;flex-direction:column;min-height:0}
body>h2,body>#error,body>#qsoPanel,body>p:last-of-type{flex:0 0 auto}
body>.panel:not(#qsoPanel){flex:1 1 auto;min-height:0;display:flex;flex-direction:column;overflow:hidden}
body>.panel:not(#qsoPanel)>.ft8-rx-legend{flex:0 0 auto}
#decodedScroll{flex:1 1 auto;min-height:0;max-height:none!important;overflow-y:auto;overscroll-behavior:contain}
body>.panel:not(#qsoPanel)>p{flex:0 0 auto;margin:5px 0 0}
/* Legend remains on a single line without consuming vertical RX space. */
.ft8-rx-legend{display:flex;align-items:center;gap:7px;white-space:nowrap;flex-wrap:nowrap;overflow-x:auto;overflow-y:hidden;min-height:25px;font-size:12px;scrollbar-width:thin}
.ft8-rx-legend label{display:inline-flex;align-items:center;gap:5px;white-space:nowrap;flex:0 0 auto}
.ft8-rx-legend span{flex:0 0 auto}
/* Only decoded table scrolls; AUTO SEQ panel styling is unchanged. */
#decodedScroll{max-height:none;min-height:0;overflow-y:auto;overflow-x:auto;overscroll-behavior:contain;scrollbar-gutter:stable}
#decodedScroll thead th{position:sticky;top:0;background:#273442;z-index:2}
@media(max-width:850px){body{padding:6px}}
@media(max-width:540px){.qso-grid:first-of-type{grid-template-columns:repeat(3,minmax(0,1fr))}#qsoPanel:not([hidden]){grid-template-columns:1fr}#qsoPanel>.rx-focus{grid-column:1/-1}th,td{padding:3px 4px;font-size:11px}}
</style></head><body>
<h2>ICweb · FT8</h2><p id="error" style="color:#ff9d91"></p>
<div class="panel" id="qsoPanel"><h2>FT8 QSO · AUTO SEQ</h2><div class="qso-grid"><label>My callsign<input id="myCall" maxlength="12" placeholder="9A3ZI" oninput="prepare()"></label><label>My grid<input id="myGrid" maxlength="8" placeholder="JN86" oninput="prepare();render()"></label><label>Selected station<input id="dxCall" maxlength="15" oninput="prepare()"></label><label>DX grid<input id="dxGrid" maxlength="8" oninput="prepare()"></label><label>RX/TXcq audio Hz<input id="dxHz" type="number" min="0" max="4000" oninput="prepare()"></label><label>Selected CQ message<input id="rxMsg" readonly></label></div><p class="qso-note" id="qsoInfo">Double-click any decoded QSO line to call the selected station with AUTO SEQ.</p><div class="qso-actions"><button type="button" onclick="clearQso()">Clear selection</button><button type="button" onclick="callCq()" style="background:#207b48">CQ · Call</button><button type="button" id="ft8SaveButton" onclick="saveFt8Qso()" style="background:#207b48">SAVE QSO</button><label style="display:inline-flex;align-items:center;gap:5px;font-size:12px;white-space:nowrap"><input type="checkbox" id="ft8AutoLog" onchange="localStorage.setItem('ft8AutoLog',this.checked?'1':'0');if(!this.checked&&$('ft8AutoCQ').checked){this.checked=true;localStorage.setItem('ft8AutoLog','1');}">Auto LOG</label><label style="display:inline-flex;align-items:center;gap:5px;font-size:12px;white-space:nowrap"><input type="checkbox" id="ft8AutoCQ" onchange="localStorage.setItem('ft8AutoCQ',this.checked?'1':'0');if(this.checked){$('ft8AutoLog').checked=true;localStorage.setItem('ft8AutoLog','1');}else{cqSession=false;}">Auto CQ</label><strong id="saveStatus"></strong></div><div class="qso-grid"><label>Sent report<input id="rstSent" maxlength="3" value="-10" oninput="prepare()"></label><label>Received report<input id="rstRecv" maxlength="3" value="-10"></label></div><div class="rx-focus" style="border-color:#53d18a;background:#16372c"><strong>MY FT8 TRANSMISSION</strong><div id="activeTx" style="font:700 21px Consolas,monospace;color:#8fffb7;margin:8px 0">No transmission yet</div><small id="activeTxInfo">Waiting for QSO to start</small></div><div class="rx-focus"><strong>SELECTED STATION TRAFFIC</strong><div id="focusedRx">Station to monitor</div><small id="rxPeriod"></small></div><div class="ft8-bottom-row"><div class="ft8-message-side"><h3>Prepared FT8 messages</h3><div class="qso-messages" id="qsoMessages"></div></div><div class="ft8-controls-side"><div class="qso-actions"><strong style="color:#8fffb7">AUTO SEQ: ON</strong><label>TX attempts <input id="maxAttempts" type="number" min="1" max="50" step="1" value="3" style="width:68px" title="Total TX attempts including the first"></label><label>TX slot <select id="txParity"><option value="even">Even (00/30)</option><option value="odd">Odd (15/45)</option></select></label><button type="button" onclick="startFt8Tx(true)" style="background:#207b48">Transmit selected message</button><button type="button" onclick="stopFt8Tx()" style="background:#9a3038">STOP</button><strong id="txStatus">Ready</strong></div><div class="ft8-band-shortcuts"><strong>FT8 FREQUENCIES shortcuts - select</strong><div class="ft8-band-row"><div id="ft8BandButtons" class="ft8-band-buttons"><small id="ft8BandStatus"></small></div></div></div></div></div>
<p class="qso-note"></div>
<div class="panel"><div class="ft8-rx-legend"><label><input type="checkbox" id="cq" onchange="render()"> CQ only</label><span>·</span><span id="shown"></span><span>·</span><span style="color:#a6f0c1">Green: not in log</span><span>·</span><span style="color:#ffb6b6">Red: already in log</span></div>
<div id="decodedScroll"><table><thead><tr><th>UTC</th><th>Report (dB)</th><th>DT (s)</th><th>Audio Hz</th><th>Message</th><th>AZ (°)</th><th>DX (km)</th><th>Country</th></tr></thead><tbody id="rows"></tbody></table></div>
<p><a href="/">Back to ICweb</a></p>
<script>let messages=[], selected=null, cqCalling=false, txOptions=[], txChoice=0, workedCalls=new Set(), workedBand='', txState={};const $=id=>document.getElementById(id);
const FT8_BANDS=[['160m',1840000],['80m',3573000],['60m',5357000],['40m',7074000],['30m',10136000],['20m',14074000],['17m',18100000],['15m',21074000],['12m',24915000],['10m',28074000],['6m',50313000]];
let ft8RadioHz=0,ft8BandBusy=false;
let autoLogHandled='';
let cqSession=false; // Ostaje aktivan dok operator ne pritisne STOP ili ne iskljuci Auto CQ
$('ft8AutoCQ').checked=localStorage.getItem('ft8AutoCQ')==='1';
$('ft8AutoLog').checked=localStorage.getItem('ft8AutoLog')==='1'||$('ft8AutoCQ').checked;

function clearDecodedOnBandChange(){messages=[];$('decodedScroll').scrollTop=0;render();}
function drawFt8Bands(){const box=$('ft8BandButtons');if(!box)return;const status=$('ft8BandStatus');box.replaceChildren();for(const [band,hz] of FT8_BANDS){const b=document.createElement('button');b.type='button';b.textContent=band;b.title=(hz/1e6).toFixed(3)+' MHz';b.className=Math.abs(ft8RadioHz-hz)<1000?'active':'';b.disabled=ft8BandBusy;b.onclick=()=>setFt8Band(band,hz);box.appendChild(b)}if(status)box.appendChild(status)}
async function setFt8Band(band,hz){if(ft8BandBusy)return;ft8BandBusy=true;drawFt8Bands();
const status=$('ft8BandStatus');status.textContent='Switching to '+band+' · '+(hz/1e6).toFixed(3)+' MHz…';try{const r=await fetch('/api/ft8/band',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({hz})});const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'Band change failed');ft8RadioHz=d.freq;clearDecodedOnBandChange();status.textContent=band+' · '+(d.freq/1e6).toFixed(3)+' MHz · USB';workedBand='';workedCalls=new Set();await loadWorkedCalls();}catch(e){status.textContent='Error: '+e.message;}finally{ft8BandBusy=false;drawFt8Bands()}}
drawFt8Bands();
function stationFrom(text){
 const a=String(text||'').trim().toUpperCase().split(/\s+/);
 const isCall=x=>/^(?=.{3,15}$)(?=.*[A-Z])(?=.*\d)[A-Z0-9]+(?:\/[A-Z0-9]+)*$/.test(x);
 if(a[0]==='CQ') {let i=1;if(a[i]==='DX'||a[i]==='TEST'||/^\d{3}$/.test(a[i]||''))i++;return {call:isCall(a[i]||'')?a[i]:'',grid:/^[A-R]{2}\d{2}([A-X]{2})?$/.test(a[i+1]||'')?a[i+1]:''};}
 if(a.length>=2&&isCall(a[0])&&isCall(a[1])){
   const mine=$('myCall').value.trim().toUpperCase();const call=a[0]===mine?a[1]:(a[1]===mine?a[0]:a[1]);
   return {call,grid:/^[A-R]{2}\d{2}([A-X]{2})?$/.test(a[2]||'')?a[2]:''};
 }
 return {call:'',grid:''};
}
function selectStation(x){const d=stationFrom(x.text);if(!d.call){$('qsoInfo').textContent='Could not identify the callsign reliably. Enter it manually.';return;}
 autoLogHandled='';cqSession=false;cqCalling=false;selected=x;txChoice=0;$('activeTx').textContent='Preparing call...';$('activeTxInfo').textContent='';$('focusedRx').textContent='Waiting for reply...';$('rxPeriod').textContent='';$('saveStatus').textContent='';$('dxCall').value=d.call;$('dxGrid').value=d.grid;$('dxHz').value=x.hz;$('rxMsg').value=x.text;
 if(Number.isFinite(x.snr)){const n=Math.max(-30,Math.min(20,Math.round(x.snr)));$('rstSent').value=(n>=0?'+':'-')+String(Math.abs(n)).padStart(2,'0');}
 prepare();render();$('qsoPanel').scrollIntoView({behavior:'smooth',block:'start'});
 // CQ: automatski odgovor u suprotnoj FT8 periodi od primljene CQ poruke.
 if(d.call){
   const match=String(x.period||'').match(/_(\d{2})(\d{2})(\d{2})(?:_[05])?$/);
   if(match){
     const rxSlot=Math.floor((Number(match[2])*60+Number(match[3]))/15);
     $('txParity').value=(rxSlot%2===0)?'odd':'even';
     startFt8Tx(true);
   }else{
     $('txStatus').textContent='RX slot unknown; select TX slot manually';
   }
 }
}
function prepare(){if(!selected||cqCalling)return;
 const me=$('myCall').value.trim().toUpperCase(),dx=$('dxCall').value.trim().toUpperCase(),grid=$('myGrid').value.trim().toUpperCase();
 const prefix=me&&dx?dx+' '+me:'';
 const report=$('rstSent').value.trim()||'-10';
 txOptions=prefix?[prefix+(grid?' '+grid:''),prefix+' '+report,prefix+' R'+report,prefix+' RR73',prefix+' 73']:[];
 const container=$('qsoMessages');container.replaceChildren();
 txOptions.forEach((msg,i)=>{const label=document.createElement('label');label.className='tx-option';
 const radio=document.createElement('input');radio.type='radio';radio.name='ft8Message';radio.checked=i===txChoice;
 radio.onchange=()=>{txChoice=i};label.appendChild(radio);label.appendChild(document.createTextNode((i+1)+'. '+msg));container.appendChild(label)});
 $('qsoInfo').textContent='RX: '+(selected.utc||'—')+' UTC · '+selected.hz+' Hz · '+selected.text+' · Sent report: '+$('rstSent').value+(Number.isFinite(selected.snr)?' (estimated SNR)':' (manual entry; no SNR measurement)');
}
async function loadWorkedCalls(){try{const r=await fetch('/api/ft8/worked',{cache:'no-store'});const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'Log unavailable');if((d.band||'')!==workedBand)return;workedCalls=new Set(d.calls||[]);render();}catch(e){$('error').textContent='Log check: '+e.message;}}
let ft8SaveBusy=false;
async function saveFt8Qso(automatic=false){if(ft8SaveBusy)return false;try{
 const call=$('dxCall').value.trim().toUpperCase(),grid=$('dxGrid').value.trim().toUpperCase();
 const rst=$('rstSent').value.trim(),rstr=$('rstRecv').value.trim();
 if(!/^[A-Z0-9/]{3,15}$/.test(call))throw Error('Invalid callsign');
 if(!rst||!rstr||rst.length>3||rstr.length>3)throw Error('Enter both FT8 reports (e.g. -10)');
 if(!automatic&&!confirm('Save FT8 QSO with '+call+' to log?'))return;
 ft8SaveBusy=true;const saveButton=document.getElementById('ft8SaveButton');if(saveButton)saveButton.disabled=true;
 $('saveStatus').textContent='Readyje...';
 const r=await fetch('/api/ft8/qso/save',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({call,grid,rst,rstr})});
 const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'Save failed');
 // Nakon potvrdenog upisa ukloni podatke prethodne veze.
 // Ne pozivamo clearQso() jer on asinkrono salje STOP i moze ometati novu predaju.
 cqCalling=false;selected=null;txOptions=[];txChoice=0;
 for(const id of ['dxCall','dxGrid','rxMsg','rstRecv'])$(id).value='';
 $('rstSent').value='-10';
 $('focusedRx').textContent='Station to monitor';$('rxPeriod').textContent='';
 $('activeTx').textContent='No transmission yet';$('activeTxInfo').textContent='QSO saved – ready for the next contact';
 $('qsoMessages').replaceChildren();$('qsoInfo').textContent='QSO saved. Select another station or call CQ.';
 $('saveStatus').textContent='Saved to log (#'+d.count+')';
 const saveBtn=$('ft8SaveButton');if(saveBtn)saveBtn.style.background='#207b48';
 await loadWorkedCalls();render();
 if(cqSession&&$('ft8AutoCQ').checked){
   // Save confirmed: only now restart CQ, never before the ADIF write succeeds.
   $('saveStatus').textContent='Saved to log (#'+d.count+') · restarting CQ...';
   await callCq(true);
 }
 return true;
 }catch(e){$('saveStatus').textContent='Auto LOG error: '+e.message;return false;}finally{ft8SaveBusy=false;const b=document.getElementById('ft8SaveButton');if(b)b.disabled=false;}}
async function callCq(automatic=false){try{
 const me=$('myCall').value.trim().toUpperCase(),grid=$('myGrid').value.trim().toUpperCase();
 if(!/^[A-Z0-9/]{3,12}$/.test(me)||!/^[A-R]{2}\d{2}([A-X]{2})?$/.test(grid))throw Error('Enter your callsign and grid locator');
 const hz=Number($('dxHz').value||1500);
 if(!Number.isFinite(hz)||hz<200||hz>2900)throw Error('CQ TX audio frequency must be 200–2900 Hz');
 const msg='CQ '+me+' '+grid;
 const limit=Number($('maxAttempts').value);
 if(!Number.isInteger(limit)||limit<1||limit>50)throw Error('CQ attempts must be between 1 and 50');
 if(!automatic&&!confirm('Call '+msg+' na '+hz+' Hz? Transmission repeats until a reply, STOP, or '+limit+' attempts.'))return;
 const r=await fetch('/api/ft8/tx/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({message:msg,hz,parity:$('txParity').value,repeat:true,auto_seq:true,cq_mode:true,sent_report:$('rstSent').value.trim(),max_attempts:limit,unlimited_cq:$('ft8AutoCQ').checked,dx_call:'',my_call:me})});
 const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'CQ could not start');
 cqSession=$('ft8AutoCQ').checked;cqCalling=true;selected={text:msg,utc:'',hz,period:''};txChoice=0;
 $('dxCall').value='';$('dxGrid').value='';$('dxHz').value=hz;$('rxMsg').value=msg;
 $('focusedRx').textContent='Waiting for a CQ reply...';$('qsoInfo').textContent='Calling CQ: '+msg+' · '+hz+' Hz';
 $('qsoMessages').textContent='1. '+msg+'\nAutomatically switches to the report after a reply.';
 $('txStatus').textContent='CQ started';$('qsoPanel').scrollIntoView({behavior:'smooth',block:'start'});
 }catch(e){$('txStatus').textContent='CQ error: '+e.message;}}
async function startFt8Tx(repeat=false){cqSession=false;try{
 if(!txOptions.length)throw Error('Select a station and enter both callsigns first');
 const hz=Number($('dxHz').value);
 const limit=Number($('maxAttempts').value);if(!Number.isInteger(limit)||limit<1||limit>50)throw Error('TX attempts must be between 1 and 50');
 $('txStatus').textContent='Preparing...';
 const r=await fetch('/api/ft8/tx/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({message:txOptions[txChoice],hz,parity:$('txParity').value,repeat:true,auto_seq:true,sent_report:$('rstSent').value.trim(),max_attempts:Number($('maxAttempts').value),dx_call:$('dxCall').value.trim().toUpperCase(),my_call:$('myCall').value.trim().toUpperCase()})});
 const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'TX could not start');
 $('txStatus').textContent='Generating FT8 signal';
 }catch(e){$('txStatus').textContent='Error: '+e.message;}}
async function stopFt8Tx(){cqSession=false;try{
 const r=await fetch('/api/ft8/tx/stop',{method:'POST'});const d=await r.json();
 if(!r.ok||!d.ok)throw Error(d.error||'STOP failed');
 $('txStatus').textContent='Stopped';
 }catch(e){$('txStatus').textContent='Error: '+e.message;}}
async function refreshFt8Tx(){try{
 const r=await fetch('/api/ft8/tx/state',{cache:'no-store'});if(!r.ok)return;
 const d=await r.json();txState=d;
 if(d.phase==='done'&&d.error==='TX attempts limit reached; no QSO progress'&&d.dx_call&&cqSession&&$('ft8AutoCQ').checked){
   cqSession=false; // prevent overlapping status polls from restarting twice
   $('rstRecv').value='';$('rstSent').value='-10';
   $('saveStatus').textContent='QSO timeout – not logged; restarting CQ...';
   await callCq(true);
   return;
 }
 // Kod CQ pozivanja DX pozivni znak stize naknadno iz AUTO SEQ stanja.
 // Prvo popuni QSO polja, pa tek onda provjeri je li veza zavrsena.
 if(cqCalling&&d.dx_call){cqCalling=false;$('dxCall').value=d.dx_call;$('rxMsg').value=d.last_rx||'';
   selected={text:d.last_rx||'',utc:'',hz:d.frequency,period:d.last_rx_period||''};
   prepare();$('focusedRx').textContent=d.last_rx||('Reply: '+d.dx_call);
   $('qsoInfo').textContent='CQ reply from '+d.dx_call+'; AUTO SEQ continues with the report';}
 // Primljeni raport mora biti upisan PRIJE automatskog spremanja QSO-a.
 if(d.auto_seq&&d.rx_report)$('rstRecv').value=d.rx_report;
 const saveBtn=$('ft8SaveButton');
 const completed=d.phase==='completed'&&!!selected&&!!$('dxCall').value.trim()&&String(d.dx_call||'').trim().toUpperCase()===$('dxCall').value.trim().toUpperCase();
 if(saveBtn)saveBtn.style.background=completed?'#c42d37':'#207b48';
 if(completed){
   const call=String(d.dx_call||$('dxCall').value||'').trim().toUpperCase();
   const key=call+'|'+String(d.slot||'')+'|'+String(d.attempts||'')+'|'+String(d.last_rx_period||'');
   if($('ft8AutoLog').checked&&key!==autoLogHandled&&!ft8SaveBusy){
     autoLogHandled=key;
     const saved=await saveFt8Qso(true);
     if(!saved)autoLogHandled=''; // Retry on next poll if ADIF write or validation failed
   }
 }
 const labels={idle:'Ready',generating:'Generating',waiting:'Waiting slot',ptt:'PTT on',transmitting:'FT8 TX-ing',done:'Transmission finished',repeat_wait:'Waiting for reply / next TX slot',answered:'Reply received – repeat stopped',completed:'QSO complete – SAVE QSO',stopped:'Stopped',error:'Error'};
 if(selected){
   const txText=String(d.message||'').trim();
   $('activeTx').textContent=txText||'Waiting to transmit...';
   const stage={generating:'Preparing',waiting:'NEXT TX MESSAGE',ptt:'PTT on',transmitting:'TRANSMITTING NOW',repeat_wait:'Last TX message – waiting for reply',completed:'QSO complete',done:'Transmission finished',stopped:'Stopped',error:'Error'};
   $('activeTxInfo').textContent=(stage[d.phase]||'Ready')+(d.slot?' · '+d.slot+' UTC':'')+(d.attempts!=null?' · Attempt '+d.attempts+'/'+d.max_attempts:'');
   if(d.auto_seq&&Number.isInteger(d.step)){
     txChoice=Math.min(4,Math.max(0,d.step));
     const options=document.querySelectorAll('input[name="ft8Message"]');
     options.forEach((o,i)=>{o.checked=i===txChoice;o.parentElement.style.background=i===txChoice?'#28533c':'';o.parentElement.style.fontWeight=i===txChoice?'700':'normal';});
   }
 }
 if(!ft8SaveBusy)$('txStatus').textContent=(labels[d.phase]||d.phase)+(d.slot&&['waiting','ptt','transmitting'].includes(d.phase)?' · '+d.slot+' UTC':'')+(d.repeat?' · TX '+d.attempts+'/'+d.max_attempts:'')+(d.auto_seq?' · AUTO SEQ step '+(d.step+1)+'/5':'')+(d.error?' · '+d.error:'');
 }catch(e){$('txStatus').textContent='Status: '+e.message;}}
function clearQso(){cqSession=false;autoLogHandled='';stopFt8Tx();cqCalling=false;selected=null;$('dxCall').value='';$('dxGrid').value='';$('dxHz').value='';$('rxMsg').value='';$('focusedRx').textContent='Station to monitor';$('rxPeriod').textContent='';$('activeTx').textContent='No transmission yet';$('activeTxInfo').textContent='Waiting for QSO to start';prepare();render();}

function isDxTraffic(x){
 const dx=$('dxCall').value.trim().toUpperCase();
 if(!selected||!dx)return false;
 const tokens=String(x.text||'').trim().toUpperCase().split(/\s+/);
 // FT8 standard: "CQ DX GRID" is sent by DX; "DEST DX REPORT" is sent by DX.
 // "DX OTHER REPORT" is sent by OTHER, not by DX. Never show our own TX.
 const me=$('myCall').value.trim().toUpperCase();
 if(tokens[0]==='CQ'||tokens[0]==='QRZ')return tokens[1]===dx;
 if(tokens.length>=3)return tokens[1]===dx && tokens[0]!==dx && tokens[1]!==me;
 return false;
}
function isDxReply(x){const me=$('myCall').value.trim().toUpperCase(),dx=$('dxCall').value.trim().toUpperCase();const a=String(x.text||'').trim().toUpperCase().split(/\s+/);return !!(selected&&me&&dx&&a[0]===me&&a[1]===dx);}
function gridCenter(grid){
 const g=String(grid||'').trim().toUpperCase();
 if(!/^[A-R]{2}\d{2}(?:[A-X]{2}(?:\d{2})?)?$/.test(g))return null;
 let lon=-180+(g.charCodeAt(0)-65)*20+Number(g[2])*2;
 let lat=-90+(g.charCodeAt(1)-65)*10+Number(g[3]);
 let w=2,h=1;
 if(g.length>=6){w/=24;h/=24;lon+=(g.charCodeAt(4)-65)*w;lat+=(g.charCodeAt(5)-65)*h;}
 if(g.length===8){w/=10;h/=10;lon+=Number(g[6])*w;lat+=Number(g[7])*h;}
 return [ (lat+h/2)*Math.PI/180,(lon+w/2)*Math.PI/180 ];
}
function cqGeo(text,origin){
 const a=String(text||'').trim().toUpperCase().split(/\s+/);
 if(a[a.length-1]==='RR73')return null;
 if(!origin||a[0]!=='CQ'||a.length<3||a.length>4||!/[0-9]/.test(a[a.length-2])||!/[A-Z]/.test(a[a.length-2]))return null;
 const dest=gridCenter(a[a.length-1]);if(!dest)return null;
 const [p,l]=origin,[q,m]=dest,d=m-l;
 const v=Math.max(0,Math.min(1,Math.sin((q-p)/2)**2+Math.cos(p)*Math.cos(q)*Math.sin(d/2)**2));
 const km=6371*2*Math.asin(Math.sqrt(v));
 const y=Math.sin(d)*Math.cos(q),x=Math.cos(p)*Math.sin(q)-Math.sin(p)*Math.cos(q)*Math.cos(d);
 const az=Math.hypot(x,y)<1e-12?'—':String(Math.round((Math.atan2(y,x)*180/Math.PI+360)%360)%360)+'°';
 return [az,String(Math.round(km))];
}
function render(){const origin=gridCenter($('myGrid').value);let rows=$('rows');rows.replaceChildren();let list=messages.filter(x=>!$('cq').checked||/^CQ\b/i.test(x.text));
const traffic=messages.filter(isDxTraffic);
if(selected){
 const latest=traffic[0];
 $('focusedRx').textContent=latest?latest.text:'Waiting for traffic from '+$('dxCall').value.trim().toUpperCase()+'...';
$('rxPeriod').innerHTML=latest?(latest.utc||'')+' UTC · '+latest.hz+' Hz · <span style="color:orange;font-size:22px;font-weight:bold;">'+traffic.length+'</span> messages in history':'';
}
let lastPeriod=null;
for(let x of list){
 let period=x.period||x.utc||'—';
 if(period!==lastPeriod){
  let sep=document.createElement('tr');sep.className='period-separator';
  let cell=document.createElement('td');cell.colSpan=8;
  let time=x.utc||period;cell.textContent='FT8 SLOT · '+time+' UTC';
  sep.appendChild(cell);rows.appendChild(sep);lastPeriod=period;
 }
 let cqCall=/^CQ\b/i.test(x.text)?stationFrom(x.text).call:'';
 let cqClass=cqCall?(workedCalls.has(cqCall)?' cq-worked':' cq-new'):'';
 let tr=document.createElement('tr');tr.className='station-row'+cqClass+(selected&&selected.period===x.period&&selected.hz===x.hz&&selected.text===x.text?' station-selected':'');tr.title='Double-click to call the station with AUTO SEQ';tr.ondblclick=()=>selectStation(x);
 for(let k of ['utc','snr','dt','hz','text']){let td=document.createElement('td');td.textContent=k==='snr'?(Number.isFinite(x.snr)?(x.snr>=0?'+':'')+x.snr.toFixed(1):'—'):x[k];tr.appendChild(td)}
 const geo=cqGeo(x.text,origin);
 for(let i=0;i<2;i++){const td=document.createElement('td');td.textContent=geo?geo[i]:'';td.style.whiteSpace='nowrap';td.style.textAlign='right';td.style.fontVariantNumeric='tabular-nums';tr.appendChild(td);}
 const country=document.createElement('td');country.textContent=x.country||'';country.style.whiteSpace='nowrap';tr.appendChild(country);
 rows.appendChild(tr);
}
$('shown').textContent=list.length+' messages shown';
 if(!list.length){let tr=document.createElement('tr'),td=document.createElement('td');td.colSpan=8;td.textContent='No decoded messages in the displayed history';tr.appendChild(td);rows.appendChild(tr)}}
async function refresh(){try{let r=await fetch('/api/ft8/state',{cache:'no-store'}),d=await r.json();
$('error').textContent=d.error||'';if(d.mycall&&!$('myCall').value)$('myCall').value=d.mycall;if(d.grid&&!$('myGrid').value)$('myGrid').value=d.grid;if(!ft8BandBusy)messages=d.messages||[];if(Number.isFinite(d.radio_freq)&&d.radio_freq>0){ft8RadioHz=d.radio_freq;drawFt8Bands()}const band=d.band||'';if(band!==workedBand){clearDecodedOnBandChange();workedBand=band;workedCalls=new Set();loadWorkedCalls();}render();}catch(e){$('error').textContent=e.message}}
refresh();setInterval(refresh,1500);loadWorkedCalls();setInterval(loadWorkedCalls,12000);refreshFt8Tx();setInterval(refreshFt8Tx,500);
let swrSeen=0;
async function checkSWR(){
  try {
    const d=await (await fetch('/api/swr/status',{cache:'no-store'})).json();
    if(d.fault!=null && d.event_id!==swrSeen){
      swrSeen=d.event_id;
      cqSession=false;
      for(const id of ['ft8AutoCQ','ft8AutoSeq','autoSeq']){const el=document.getElementById(id);if(el)el.checked=false;}
      await stopFt8Tx();
      // Jedna potvrda po alarmu, bez dva uzastopna popup prozora.
      alert('PREVISOK SWR: '+Number(d.fault).toFixed(2)+':1 (granica 1.40:1)!\nPredaja i CW makro su prekinuti.\nProvjeri antenu i prilagodbu.\nOK = potvrdi alarm i pokušaj otključati TX.');
      const reset=await fetch('/api/swr/reset',{method:'POST'});
      if(!reset.ok){const info=await reset.json();console.warn('SWR blokada ostaje aktivna:',info.error||reset.status);}
    }
  }catch(e){}
}
checkSWR();setInterval(checkSWR,750);
</script></body></html>'''
FT4_RX_PAGE = r'''<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>ICweb FT4 RX</title>
<style>body{font:14px system-ui;background:#10141a;color:#e6edf3;max-width:980px;margin:18px auto;padding:12px}
h2{color:#f5a524}.panel{background:#1a212b;border-radius:10px;padding:14px;margin:10px 0}
strong{color:#a7d8ff}code{overflow-wrap:anywhere}a{color:#8fc9ff}table{border-collapse:collapse;width:100%}
th,td{padding:7px 9px;text-align:left;border-bottom:1px solid #384250}th{color:#f5a524}
tr:nth-child(even){background:#222b36}label{cursor:pointer}
tr.period-separator td{background:#26384a!important;color:#f5a524;font-weight:700;border-top:2px solid #f5a524;border-bottom:1px solid #526779;padding:7px 10px;letter-spacing:.3px}
tr.period-separator:first-child td{border-top:2px solid #f5a524}tr.station-row{cursor:pointer}tr.station-row:hover{background:#36516b!important}tr.station-selected{outline:2px solid #e8c35b;outline-offset:-2px}tr.cq-new{background:#174c31!important;color:#c9ffdc}tr.cq-worked{background:#65282c!important;color:#ffd4d4}tr.cq-new:hover{background:#246943!important}tr.cq-worked:hover{background:#85343a!important}.rx-focus{background:#253b32;border:2px solid #e8c35b;border-radius:8px;padding:12px;margin:12px 0}.rx-focus #focusedRx{font:700 19px Consolas,monospace;color:#ffde7b;margin:8px 0}.rx-focus small{color:#b9c7d6}tr.dx-answer{background:#71531c!important;color:#ffe5a0;font-weight:700}.qso-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px}.qso-grid input{width:100%;box-sizing:border-box;background:#10141a;color:#e6edf3;border:1px solid #526779;border-radius:5px;padding:8px}.qso-actions{margin-top:12px;display:flex;gap:8px;flex-wrap:wrap}.qso-actions button{background:#315779;border:1px solid #5d7b99;color:white;border-radius:6px;padding:8px 12px;cursor:pointer}.qso-actions button:hover{background:#44769e}.qso-messages{font-family:Consolas,monospace;white-space:pre-wrap;line-height:1.8;color:#cde7cf}.qso-note{color:#aebbc9;font-size:12px}.tx-option{display:block;padding:5px;border-bottom:1px solid #384250;cursor:pointer}.tx-option:hover{background:#2c4054}.tx-option input{margin-right:10px}select{background:#10141a;color:#e6edf3;padding:6px}
/* Compact FT4 layout: presentation only, no TX/RX logic changes */
*{box-sizing:border-box}
body{max-width:750px;width:100%;margin:0 auto;padding:8px 10px;font-size:12px}
body>h2{font-size:17px;margin:2px 0 5px}
#error:empty{display:none}#error{margin:3px 0}
h2{font-size:15px;margin:0 0 7px}h3{font-size:13px;margin:7px 0 4px}
.panel{padding:9px 11px;margin:6px 0;border-radius:7px}
.qso-grid{grid-template-columns:repeat(6,minmax(0,1fr));gap:4px}
.qso-grid label{font-size:10px;color:#b9c8d7;min-width:0;white-space:nowrap}
.qso-grid input{display:block;margin-top:2px;padding:3px 4px;height:25px;font-size:11px;min-width:0}
.qso-note{font-size:11px;margin:5px 0;line-height:1.3}
.qso-actions{margin-top:6px;gap:6px;align-items:center}
.qso-actions button{padding:5px 9px;font-size:12px}
.qso-actions input,.qso-actions select{font-size:12px}
.rx-focus{padding:6px 9px;margin:5px 0;border-width:1px;border-radius:6px}
.rx-focus strong{font-size:11px}
.rx-focus #focusedRx{font-size:16px;margin:3px 0}
.rx-focus #activeTx{font-size:16px!important;margin:3px 0!important}
.rx-focus small{font-size:10px}
.qso-messages{font-size:12px;line-height:1.3;max-height:120px;overflow:auto}
.tx-option{padding:2px 3px}
#qsoPanel:not([hidden]){display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:5px 12px;align-items:start}
#qsoPanel>h2,#qsoPanel>.qso-grid:first-of-type,#qsoPanel>#qsoInfo,#qsoPanel>.qso-actions:first-of-type,#qsoPanel>.qso-grid:nth-of-type(2),#qsoPanel>.qso-actions:last-of-type,#qsoPanel>.qso-note:last-child{grid-column:1/-1}
#qsoPanel>.rx-focus{grid-row:auto}
#qsoPanel>h3{grid-column:1/-1;margin:1px 0 0}
#qsoPanel>.qso-messages{grid-column:1/-1}
.panel table{font-size:12px;width:100%}
th,td{padding:4px 7px;line-height:1.25}
tr.period-separator td{padding:4px 7px}
/* FT4 poruke lijevo, AUTO SEQ kontrole desno: vise mjesta za RX tablicu. */
#qsoPanel>.ft4-bottom-row{grid-column:1/-1;display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:12px;align-items:start}
.ft4-message-side,.ft4-controls-side{min-width:0}
.ft4-message-side h3{margin:1px 0 4px}
.ft4-message-side .qso-messages{max-height:none;min-height:132px;overflow:visible;line-height:1.35}
.ft4-controls-side .qso-actions{margin-top:0;align-items:center}
.ft4-controls-side .qso-actions label{display:inline-flex;align-items:center;gap:4px}
@media(max-width:540px){#qsoPanel>.ft4-bottom-row{grid-template-columns:1fr;gap:6px}.ft4-message-side .qso-messages{min-height:0}}
.ft4-band-shortcuts{margin-top:10px;padding-top:8px;border-top:1px solid #465466}.ft4-band-shortcuts strong{font-size:11px;color:#b9c8d7}.ft4-band-buttons{display:flex;flex-wrap:wrap;gap:4px;margin-top:5px}.ft4-band-buttons button{padding:5px 7px;font:600 11px Consolas,monospace;background:#29425a;border:1px solid #536d84;border-radius:5px}.ft4-band-buttons button.active{background:#216f52;border-color:#66d39c}.ft4-band-buttons button:disabled{opacity:.45;cursor:not-allowed}.ft4-band-row{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-top:5px}.ft4-band-row .ft4-band-buttons{margin-top:0;align-items:center;width:100%}.ft4-band-shortcuts small{display:block;margin-top:0;margin-left:8px;color:#66d39c;font-size:13px;font-weight:bold;white-space:nowrap}
/* Zakljucaj FT4 stranicu: samo prijemna tablica smije se pomicati. */
html{height:100%;overflow:hidden}
body{height:100vh;height:100dvh;overflow:hidden;display:flex;flex-direction:column;min-height:0}
body>h2,body>#error,body>#qsoPanel,body>p:last-of-type{flex:0 0 auto}
body>.panel:not(#qsoPanel){flex:1 1 auto;min-height:0;display:flex;flex-direction:column;overflow:hidden}
body>.panel:not(#qsoPanel)>.ft4-rx-legend{flex:0 0 auto}
#decodedScroll{flex:1 1 auto;min-height:0;max-height:none!important;overflow-y:auto;overscroll-behavior:contain}
body>.panel:not(#qsoPanel)>p{flex:0 0 auto;margin:5px 0 0}
/* Legend remains on a single line without consuming vertical RX space. */
.ft4-rx-legend{display:flex;align-items:center;gap:7px;white-space:nowrap;flex-wrap:nowrap;overflow-x:auto;overflow-y:hidden;min-height:25px;font-size:12px;scrollbar-width:thin}
.ft4-rx-legend label{display:inline-flex;align-items:center;gap:5px;white-space:nowrap;flex:0 0 auto}
.ft4-rx-legend span{flex:0 0 auto}
/* Only decoded table scrolls; AUTO SEQ panel styling is unchanged. */
#decodedScroll{max-height:none;min-height:0;overflow-y:auto;overflow-x:auto;overscroll-behavior:contain;scrollbar-gutter:stable}
#decodedScroll thead th{position:sticky;top:0;background:#273442;z-index:2}
@media(max-width:850px){body{padding:6px}}
@media(max-width:540px){.qso-grid:first-of-type{grid-template-columns:repeat(3,minmax(0,1fr))}#qsoPanel:not([hidden]){grid-template-columns:1fr}#qsoPanel>.rx-focus{grid-column:1/-1}th,td{padding:3px 4px;font-size:11px}}
</style></head><body>
<h2>ICweb · FT4</h2><p id="error" style="color:#ff9d91"></p>
<div class="panel" id="qsoPanel"><h2>FT4 QSO · AUTO SEQ</h2><div class="qso-grid"><label>My callsign<input id="myCall" maxlength="12" placeholder="9A3ZI" oninput="prepare()"></label><label>My grid<input id="myGrid" maxlength="8" placeholder="JN86" oninput="prepare();render()"></label><label>Selected station<input id="dxCall" maxlength="15" oninput="prepare()"></label><label>DX grid<input id="dxGrid" maxlength="8" oninput="prepare()"></label><label>RX/TXcq audio Hz<input id="dxHz" type="number" min="0" max="4000" oninput="prepare()"></label><label>Selected CQ message<input id="rxMsg" readonly></label></div><p class="qso-note" id="qsoInfo">Double-click any decoded QSO line to call the selected station with AUTO SEQ.</p><div class="qso-actions"><button type="button" onclick="clearQso()">Clear selection</button><button type="button" onclick="callCq()" style="background:#207b48">CQ · Call</button><button type="button" id="ft4SaveButton" onclick="saveFt8Qso()" style="background:#207b48">SAVE QSO</button><label style="display:inline-flex;align-items:center;gap:5px;font-size:12px;white-space:nowrap"><input type="checkbox" id="ft4AutoLog" onchange="localStorage.setItem('ft4AutoLog',this.checked?'1':'0');if(!this.checked&&$('ft4AutoCQ').checked){this.checked=true;localStorage.setItem('ft4AutoLog','1');}">Auto LOG</label><label style="display:inline-flex;align-items:center;gap:5px;font-size:12px;white-space:nowrap"><input type="checkbox" id="ft4AutoCQ" onchange="localStorage.setItem('ft4AutoCQ',this.checked?'1':'0');if(this.checked){$('ft4AutoLog').checked=true;localStorage.setItem('ft4AutoLog','1');}else{cqSession=false;}">Auto CQ</label><strong id="saveStatus"></strong></div><div class="qso-grid"><label>Sent report<input id="rstSent" maxlength="3" value="-10" oninput="prepare()"></label><label>Received report<input id="rstRecv" maxlength="3" value="-10"></label></div><div class="rx-focus" style="border-color:#53d18a;background:#16372c"><strong>MY FT4 TRANSMISSION</strong><div id="activeTx" style="font:700 21px Consolas,monospace;color:#8fffb7;margin:8px 0">No transmission yet</div><small id="activeTxInfo">Waiting for QSO to start</small></div><div class="rx-focus"><strong>SELECTED STATION TRAFFIC</strong><div id="focusedRx">Station to monitor</div><small id="rxPeriod"></small></div><div class="ft4-bottom-row"><div class="ft4-message-side"><h3>Prepared FT4 messages</h3><div class="qso-messages" id="qsoMessages"></div></div><div class="ft4-controls-side"><div class="qso-actions"><strong style="color:#8fffb7">AUTO SEQ: ON</strong><label>TX attempts <input id="maxAttempts" type="number" min="1" max="50" step="1" value="3" style="width:68px" title="Total TX attempts including the first"></label><label>TX slot <select id="txParity"><option value="even">Even (00/15/30/45)</option><option value="odd">Odd (07.5/22.5/37.5/52.5)</option></select></label><button type="button" onclick="startFt8Tx(true)" style="background:#207b48">Transmit selected message</button><button type="button" onclick="stopFt8Tx()" style="background:#9a3038">STOP</button><strong id="txStatus">Ready</strong></div><div class="ft4-band-shortcuts"><strong>FT4 FREQUENCIES shortcuts - select</strong><div class="ft4-band-row"><div id="ft4BandButtons" class="ft4-band-buttons"><small id="ft4BandStatus"></small></div></div></div></div></div>
<p class="qso-note"></div>
<div class="panel"><div class="ft4-rx-legend"><label><input type="checkbox" id="cq" onchange="render()"> CQ only</label><span>·</span><span id="shown"></span><span>·</span><span style="color:#a6f0c1">Green: not in log</span><span>·</span><span style="color:#ffb6b6">Red: already in log</span></div>
<div id="decodedScroll"><table><thead><tr><th>UTC</th><th>Report (dB)</th><th>DT (s)</th><th>Audio Hz</th><th>Message</th><th>AZ (°)</th><th>DX (km)</th><th>Country</th></tr></thead><tbody id="rows"></tbody></table></div>
<p><a href="/">Back to ICweb</a></p>
<script>let messages=[], selected=null, cqCalling=false, txOptions=[], txChoice=0, workedCalls=new Set(), workedBand='', txState={};const $=id=>document.getElementById(id);
const FT4_BANDS=[['160m',1840000],['80m',3575000],['60m',5357000],['40m',7047500],['30m',10140000],['20m',14080000],['17m',18104000],['15m',21140000],['12m',24919000],['10m',28180000],['6m',50318000]];
let ft4RadioHz=0,ft4BandBusy=false;
let autoLogHandled='';
let cqSession=false; // Ostaje aktivan dok operator ne pritisne STOP ili ne iskljuci Auto CQ
$('ft4AutoCQ').checked=localStorage.getItem('ft4AutoCQ')==='1';
$('ft4AutoLog').checked=localStorage.getItem('ft4AutoLog')==='1'||$('ft4AutoCQ').checked;

function clearDecodedOnBandChange(){messages=[];$('decodedScroll').scrollTop=0;render();}
function drawFt8Bands(){const box=$('ft4BandButtons');if(!box)return;const status=$('ft4BandStatus');box.replaceChildren();for(const [band,hz] of FT4_BANDS){const b=document.createElement('button');b.type='button';b.textContent=band;b.title=(hz/1e6).toFixed(3)+' MHz';b.className=Math.abs(ft4RadioHz-hz)<1000?'active':'';b.disabled=ft4BandBusy;b.onclick=()=>setFt8Band(band,hz);box.appendChild(b)}if(status)box.appendChild(status)}
async function setFt8Band(band,hz){if(ft4BandBusy)return;ft4BandBusy=true;drawFt8Bands();
const status=$('ft4BandStatus');status.textContent='Switching to '+band+' · '+(hz/1e6).toFixed(3)+' MHz…';try{const r=await fetch('/api/ft4/band',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({hz})});const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'Band change failed');ft4RadioHz=d.freq;clearDecodedOnBandChange();status.textContent=band+' · '+(d.freq/1e6).toFixed(3)+' MHz · USB';workedBand='';workedCalls=new Set();await loadWorkedCalls();}catch(e){status.textContent='Error: '+e.message;}finally{ft4BandBusy=false;drawFt8Bands()}}
drawFt8Bands();
function stationFrom(text){
 const a=String(text||'').trim().toUpperCase().split(/\s+/);
 const isCall=x=>/^(?=.{3,15}$)(?=.*[A-Z])(?=.*\d)[A-Z0-9]+(?:\/[A-Z0-9]+)*$/.test(x);
 if(a[0]==='CQ') {let i=1;if(a[i]==='DX'||a[i]==='TEST'||/^\d{3}$/.test(a[i]||''))i++;return {call:isCall(a[i]||'')?a[i]:'',grid:/^[A-R]{2}\d{2}([A-X]{2})?$/.test(a[i+1]||'')?a[i+1]:''};}
 if(a.length>=2&&isCall(a[0])&&isCall(a[1])){
   const mine=$('myCall').value.trim().toUpperCase();const call=a[0]===mine?a[1]:(a[1]===mine?a[0]:a[1]);
   return {call,grid:/^[A-R]{2}\d{2}([A-X]{2})?$/.test(a[2]||'')?a[2]:''};
 }
 return {call:'',grid:''};
}
function selectStation(x){const d=stationFrom(x.text);if(!d.call){$('qsoInfo').textContent='Could not identify the callsign reliably. Enter it manually.';return;}
 autoLogHandled='';cqSession=false;cqCalling=false;selected=x;txChoice=0;$('activeTx').textContent='Preparing call...';$('activeTxInfo').textContent='';$('focusedRx').textContent='Waiting for reply...';$('rxPeriod').textContent='';$('saveStatus').textContent='';$('dxCall').value=d.call;$('dxGrid').value=d.grid;$('dxHz').value=x.hz;$('rxMsg').value=x.text;
 if(Number.isFinite(x.snr)){const n=Math.max(-30,Math.min(20,Math.round(x.snr)));$('rstSent').value=(n>=0?'+':'-')+String(Math.abs(n)).padStart(2,'0');}
 prepare();render();$('qsoPanel').scrollIntoView({behavior:'smooth',block:'start'});
 // CQ: automatski odgovor u suprotnoj FT4 periodi od primljene CQ poruke.
 if(d.call){
   const match=String(x.period||'').match(/_(\d{2})(\d{2})(\d{2})(?:_[05])?$/);
   if(match){
     const rxSlot=Math.floor((Number(match[2])*60+Number(match[3])+(String(x.period).endsWith('_5')?0.5:0))/7.5);
     $('txParity').value=(rxSlot%2===0)?'odd':'even';
     startFt8Tx(true);
   }else{
     $('txStatus').textContent='RX slot unknown; select TX slot manually';
   }
 }
}
function prepare(){if(!selected||cqCalling)return;
 const me=$('myCall').value.trim().toUpperCase(),dx=$('dxCall').value.trim().toUpperCase(),grid=$('myGrid').value.trim().toUpperCase();
 const prefix=me&&dx?dx+' '+me:'';
 const report=$('rstSent').value.trim()||'-10';
 txOptions=prefix?[prefix+(grid?' '+grid:''),prefix+' '+report,prefix+' R'+report,prefix+' RR73',prefix+' 73']:[];
 const container=$('qsoMessages');container.replaceChildren();
 txOptions.forEach((msg,i)=>{const label=document.createElement('label');label.className='tx-option';
 const radio=document.createElement('input');radio.type='radio';radio.name='ft4Message';radio.checked=i===txChoice;
 radio.onchange=()=>{txChoice=i};label.appendChild(radio);label.appendChild(document.createTextNode((i+1)+'. '+msg));container.appendChild(label)});
 $('qsoInfo').textContent='RX: '+(selected.utc||'—')+' UTC · '+selected.hz+' Hz · '+selected.text+' · Sent report: '+$('rstSent').value+(Number.isFinite(selected.snr)?' (estimated SNR)':' (manual entry; no SNR measurement)');
}
async function loadWorkedCalls(){try{const r=await fetch('/api/ft4/worked',{cache:'no-store'});const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'Log unavailable');if((d.band||'')!==workedBand)return;workedCalls=new Set(d.calls||[]);render();}catch(e){$('error').textContent='Log check: '+e.message;}}
let ft4SaveBusy=false;
async function saveFt8Qso(automatic=false){if(ft4SaveBusy)return false;try{
 const call=$('dxCall').value.trim().toUpperCase(),grid=$('dxGrid').value.trim().toUpperCase();
 const rst=$('rstSent').value.trim(),rstr=$('rstRecv').value.trim();
 if(!/^[A-Z0-9/]{3,15}$/.test(call))throw Error('Invalid callsign');
 if(!rst||!rstr||rst.length>3||rstr.length>3)throw Error('Enter both FT4 reports (e.g. -10)');
 if(!automatic&&!confirm('Save FT4 QSO with '+call+' to log?'))return;
 ft4SaveBusy=true;const saveButton=document.getElementById('ft4SaveButton');if(saveButton)saveButton.disabled=true;
 $('saveStatus').textContent='Readyje...';
 const r=await fetch('/api/ft4/qso/save',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({call,grid,rst,rstr})});
 const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'Save failed');
 // Nakon potvrdenog upisa ukloni podatke prethodne veze.
 // Ne pozivamo clearQso() jer on asinkrono salje STOP i moze ometati novu predaju.
 cqCalling=false;selected=null;txOptions=[];txChoice=0;
 for(const id of ['dxCall','dxGrid','rxMsg','rstRecv'])$(id).value='';
 $('rstSent').value='-10';
 $('focusedRx').textContent='Station to monitor';$('rxPeriod').textContent='';
 $('activeTx').textContent='No transmission yet';$('activeTxInfo').textContent='QSO saved – ready for the next contact';
 $('qsoMessages').replaceChildren();$('qsoInfo').textContent='QSO saved. Select another station or call CQ.';
 $('saveStatus').textContent='Saved to log (#'+d.count+')';
 const saveBtn=$('ft4SaveButton');if(saveBtn)saveBtn.style.background='#207b48';
 await loadWorkedCalls();render();
 if(cqSession&&$('ft4AutoCQ').checked){
   // Save confirmed: only now restart CQ, never before the ADIF write succeeds.
   $('saveStatus').textContent='Saved to log (#'+d.count+') · restarting CQ...';
   await callCq(true);
 }
 return true;
 }catch(e){$('saveStatus').textContent='Auto LOG error: '+e.message;return false;}finally{ft4SaveBusy=false;const b=document.getElementById('ft4SaveButton');if(b)b.disabled=false;}}
async function callCq(automatic=false){try{
 const me=$('myCall').value.trim().toUpperCase(),grid=$('myGrid').value.trim().toUpperCase();
 if(!/^[A-Z0-9/]{3,12}$/.test(me)||!/^[A-R]{2}\d{2}([A-X]{2})?$/.test(grid))throw Error('Enter your callsign and grid locator');
 const hz=Number($('dxHz').value||1500);
 if(!Number.isFinite(hz)||hz<200||hz>2900)throw Error('CQ TX audio frequency must be 200–2900 Hz');
 const msg='CQ '+me+' '+grid;
 const limit=Number($('maxAttempts').value);
 if(!Number.isInteger(limit)||limit<1||limit>50)throw Error('CQ attempts must be between 1 and 50');
 if(!automatic&&!confirm('Call '+msg+' na '+hz+' Hz? Transmission repeats until a reply, STOP, or '+limit+' attempts.'))return;
 const r=await fetch('/api/ft4/tx/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({message:msg,hz,parity:$('txParity').value,repeat:true,auto_seq:true,cq_mode:true,sent_report:$('rstSent').value.trim(),max_attempts:limit,unlimited_cq:$('ft4AutoCQ').checked,dx_call:'',my_call:me})});
 const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'CQ could not start');
 cqSession=$('ft4AutoCQ').checked;cqCalling=true;selected={text:msg,utc:'',hz,period:''};txChoice=0;
 $('dxCall').value='';$('dxGrid').value='';$('dxHz').value=hz;$('rxMsg').value=msg;
 $('focusedRx').textContent='Waiting for a CQ reply...';$('qsoInfo').textContent='Calling CQ: '+msg+' · '+hz+' Hz';
 $('qsoMessages').textContent='1. '+msg+'\nAutomatically switches to the report after a reply.';
 $('txStatus').textContent='CQ started';$('qsoPanel').scrollIntoView({behavior:'smooth',block:'start'});
 }catch(e){$('txStatus').textContent='CQ error: '+e.message;}}
async function startFt8Tx(repeat=false){cqSession=false;try{
 if(!txOptions.length)throw Error('Select a station and enter both callsigns first');
 const hz=Number($('dxHz').value);
 const limit=Number($('maxAttempts').value);if(!Number.isInteger(limit)||limit<1||limit>50)throw Error('TX attempts must be between 1 and 50');
 $('txStatus').textContent='Preparing...';
 const r=await fetch('/api/ft4/tx/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({message:txOptions[txChoice],hz,parity:$('txParity').value,repeat:true,auto_seq:true,sent_report:$('rstSent').value.trim(),max_attempts:Number($('maxAttempts').value),dx_call:$('dxCall').value.trim().toUpperCase(),my_call:$('myCall').value.trim().toUpperCase()})});
 const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'TX could not start');
 $('txStatus').textContent='Generating FT4 signal';
 }catch(e){$('txStatus').textContent='Error: '+e.message;}}
async function stopFt8Tx(){cqSession=false;try{
 const r=await fetch('/api/ft4/tx/stop',{method:'POST'});const d=await r.json();
 if(!r.ok||!d.ok)throw Error(d.error||'STOP failed');
 $('txStatus').textContent='Stopped';
 }catch(e){$('txStatus').textContent='Error: '+e.message;}}
async function refreshFt8Tx(){try{
 const r=await fetch('/api/ft4/tx/state',{cache:'no-store'});if(!r.ok)return;
 const d=await r.json();txState=d;
 if(d.phase==='done'&&d.error==='TX attempts limit reached; no QSO progress'&&d.dx_call&&cqSession&&$('ft4AutoCQ').checked){
   cqSession=false; // prevent overlapping status polls from restarting twice
   $('rstRecv').value='';$('rstSent').value='-10';
   $('saveStatus').textContent='QSO timeout – not logged; restarting CQ...';
   await callCq(true);
   return;
 }
 // Kod CQ pozivanja DX pozivni znak stize naknadno iz AUTO SEQ stanja.
 // Prvo popuni QSO polja, pa tek onda provjeri je li veza zavrsena.
 if(cqCalling&&d.dx_call){cqCalling=false;$('dxCall').value=d.dx_call;$('rxMsg').value=d.last_rx||'';
   selected={text:d.last_rx||'',utc:'',hz:d.frequency,period:d.last_rx_period||''};
   prepare();$('focusedRx').textContent=d.last_rx||('Reply: '+d.dx_call);
   $('qsoInfo').textContent='CQ reply from '+d.dx_call+'; AUTO SEQ continues with the report';}
 // Primljeni raport mora biti upisan PRIJE automatskog spremanja QSO-a.
 if(d.auto_seq&&d.rx_report)$('rstRecv').value=d.rx_report;
 const saveBtn=$('ft4SaveButton');
 const completed=d.phase==='completed'&&!!selected&&!!$('dxCall').value.trim()&&String(d.dx_call||'').trim().toUpperCase()===$('dxCall').value.trim().toUpperCase();
 if(saveBtn)saveBtn.style.background=completed?'#c42d37':'#207b48';
 if(completed){
   const call=String(d.dx_call||$('dxCall').value||'').trim().toUpperCase();
   const key=call+'|'+String(d.slot||'')+'|'+String(d.attempts||'')+'|'+String(d.last_rx_period||'');
   if($('ft4AutoLog').checked&&key!==autoLogHandled&&!ft4SaveBusy){
     autoLogHandled=key;
     const saved=await saveFt8Qso(true);
     if(!saved)autoLogHandled=''; // Retry on next poll if ADIF write or validation failed
   }
 }
 const labels={idle:'Ready',generating:'Generating',waiting:'Waiting slot',ptt:'PTT on',transmitting:'FT4 TX-ing',done:'Transmission finished',repeat_wait:'Waiting for reply / next TX slot',answered:'Reply received – repeat stopped',completed:'QSO complete – SAVE QSO',stopped:'Stopped',error:'Error'};
 if(selected){
   const txText=String(d.message||'').trim();
   $('activeTx').textContent=txText||'Waiting to transmit...';
   const stage={generating:'Preparing',waiting:'NEXT TX MESSAGE',ptt:'PTT on',transmitting:'TRANSMITTING NOW',repeat_wait:'Last TX message – waiting for reply',completed:'QSO complete',done:'Transmission finished',stopped:'Stopped',error:'Error'};
   $('activeTxInfo').textContent=(stage[d.phase]||'Ready')+(d.slot?' · '+d.slot+' UTC':'')+(d.attempts!=null?' · Attempt '+d.attempts+'/'+d.max_attempts:'');
   if(d.auto_seq&&Number.isInteger(d.step)){
     txChoice=Math.min(4,Math.max(0,d.step));
     const options=document.querySelectorAll('input[name="ft4Message"]');
     options.forEach((o,i)=>{o.checked=i===txChoice;o.parentElement.style.background=i===txChoice?'#28533c':'';o.parentElement.style.fontWeight=i===txChoice?'700':'normal';});
   }
 }
 if(!ft4SaveBusy)$('txStatus').textContent=(labels[d.phase]||d.phase)+(d.slot&&['waiting','ptt','transmitting'].includes(d.phase)?' · '+d.slot+' UTC':'')+(d.repeat?' · TX '+d.attempts+'/'+d.max_attempts:'')+(d.auto_seq?' · AUTO SEQ step '+(d.step+1)+'/5':'')+(d.error?' · '+d.error:'');
 }catch(e){$('txStatus').textContent='Status: '+e.message;}}
function clearQso(){cqSession=false;autoLogHandled='';stopFt8Tx();cqCalling=false;selected=null;$('dxCall').value='';$('dxGrid').value='';$('dxHz').value='';$('rxMsg').value='';$('focusedRx').textContent='Station to monitor';$('rxPeriod').textContent='';$('activeTx').textContent='No transmission yet';$('activeTxInfo').textContent='Waiting for QSO to start';prepare();render();}

function isDxTraffic(x){
 const dx=$('dxCall').value.trim().toUpperCase();
 if(!selected||!dx)return false;
 const tokens=String(x.text||'').trim().toUpperCase().split(/\s+/);
 // FT4 standard: "CQ DX GRID" is sent by DX; "DEST DX REPORT" is sent by DX.
 // "DX OTHER REPORT" is sent by OTHER, not by DX. Never show our own TX.
 const me=$('myCall').value.trim().toUpperCase();
 if(tokens[0]==='CQ'||tokens[0]==='QRZ')return tokens[1]===dx;
 if(tokens.length>=3)return tokens[1]===dx && tokens[0]!==dx && tokens[1]!==me;
 return false;
}
function isDxReply(x){const me=$('myCall').value.trim().toUpperCase(),dx=$('dxCall').value.trim().toUpperCase();const a=String(x.text||'').trim().toUpperCase().split(/\s+/);return !!(selected&&me&&dx&&a[0]===me&&a[1]===dx);}
function gridCenter(grid){
 const g=String(grid||'').trim().toUpperCase();
 if(!/^[A-R]{2}\d{2}(?:[A-X]{2}(?:\d{2})?)?$/.test(g))return null;
 let lon=-180+(g.charCodeAt(0)-65)*20+Number(g[2])*2;
 let lat=-90+(g.charCodeAt(1)-65)*10+Number(g[3]);
 let w=2,h=1;
 if(g.length>=6){w/=24;h/=24;lon+=(g.charCodeAt(4)-65)*w;lat+=(g.charCodeAt(5)-65)*h;}
 if(g.length===8){w/=10;h/=10;lon+=Number(g[6])*w;lat+=Number(g[7])*h;}
 return [ (lat+h/2)*Math.PI/180,(lon+w/2)*Math.PI/180 ];
}
function cqGeo(text,origin){
 const a=String(text||'').trim().toUpperCase().split(/\s+/);
 if(a[a.length-1]==='RR73')return null;
 if(!origin||a[0]!=='CQ'||a.length<3||a.length>4||!/[0-9]/.test(a[a.length-2])||!/[A-Z]/.test(a[a.length-2]))return null;
 const dest=gridCenter(a[a.length-1]);if(!dest)return null;
 const [p,l]=origin,[q,m]=dest,d=m-l;
 const v=Math.max(0,Math.min(1,Math.sin((q-p)/2)**2+Math.cos(p)*Math.cos(q)*Math.sin(d/2)**2));
 const km=6371*2*Math.asin(Math.sqrt(v));
 const y=Math.sin(d)*Math.cos(q),x=Math.cos(p)*Math.sin(q)-Math.sin(p)*Math.cos(q)*Math.cos(d);
 const az=Math.hypot(x,y)<1e-12?'—':String(Math.round((Math.atan2(y,x)*180/Math.PI+360)%360)%360)+'°';
 return [az,String(Math.round(km))];
}
function render(){const origin=gridCenter($('myGrid').value);let rows=$('rows');rows.replaceChildren();let list=messages.filter(x=>!$('cq').checked||/^CQ\b/i.test(x.text));
const traffic=messages.filter(isDxTraffic);
if(selected){
 const latest=traffic[0];
 $('focusedRx').textContent=latest?latest.text:'Waiting for traffic from '+$('dxCall').value.trim().toUpperCase()+'...';
$('rxPeriod').innerHTML=latest?(latest.utc||'')+' UTC · '+latest.hz+' Hz · <span style="color:orange;font-size:22px;font-weight:bold;">'+traffic.length+'</span> messages in history':'';
}
let lastPeriod=null;
for(let x of list){
 let period=x.period||x.utc||'—';
 if(period!==lastPeriod){
  let sep=document.createElement('tr');sep.className='period-separator';
  let cell=document.createElement('td');cell.colSpan=8;
  let time=x.utc||period;cell.textContent='FT4 SLOT · '+time+' UTC';
  sep.appendChild(cell);rows.appendChild(sep);lastPeriod=period;
 }
 let cqCall=/^CQ\b/i.test(x.text)?stationFrom(x.text).call:'';
 let cqClass=cqCall?(workedCalls.has(cqCall)?' cq-worked':' cq-new'):'';
 let tr=document.createElement('tr');tr.className='station-row'+cqClass+(selected&&selected.period===x.period&&selected.hz===x.hz&&selected.text===x.text?' station-selected':'');tr.title='Double-click to call the station with AUTO SEQ';tr.ondblclick=()=>selectStation(x);
 for(let k of ['utc','snr','dt','hz','text']){let td=document.createElement('td');td.textContent=k==='snr'?(Number.isFinite(x.snr)?(x.snr>=0?'+':'')+x.snr.toFixed(1):'—'):x[k];tr.appendChild(td)}
 const geo=cqGeo(x.text,origin);
 for(let i=0;i<2;i++){const td=document.createElement('td');td.textContent=geo?geo[i]:'';td.style.whiteSpace='nowrap';td.style.textAlign='right';td.style.fontVariantNumeric='tabular-nums';tr.appendChild(td);}
 const country=document.createElement('td');country.textContent=x.country||'';country.style.whiteSpace='nowrap';tr.appendChild(country);
 rows.appendChild(tr);
}
$('shown').textContent=list.length+' messages shown';
 if(!list.length){let tr=document.createElement('tr'),td=document.createElement('td');td.colSpan=8;td.textContent='No decoded messages in the displayed history';tr.appendChild(td);rows.appendChild(tr)}}
async function refresh(){try{let r=await fetch('/api/ft4/state',{cache:'no-store'}),d=await r.json();
$('error').textContent=d.error||'';if(d.mycall&&!$('myCall').value)$('myCall').value=d.mycall;if(d.grid&&!$('myGrid').value)$('myGrid').value=d.grid;if(!ft4BandBusy)messages=d.messages||[];if(Number.isFinite(d.radio_freq)&&d.radio_freq>0){ft4RadioHz=d.radio_freq;drawFt8Bands()}const band=d.band||'';if(band!==workedBand){clearDecodedOnBandChange();workedBand=band;workedCalls=new Set();loadWorkedCalls();}render();}catch(e){$('error').textContent=e.message}}
refresh();setInterval(refresh,1500);loadWorkedCalls();setInterval(loadWorkedCalls,12000);refreshFt8Tx();setInterval(refreshFt8Tx,500);
let swrSeen=0;
async function checkSWR(){
  try {
    const d=await (await fetch('/api/swr/status',{cache:'no-store'})).json();
    if(d.fault!=null && d.event_id!==swrSeen){
      swrSeen=d.event_id;
      cqSession=false;
      for(const id of ['ft4AutoCQ','ft4AutoSeq','autoSeq']){const el=document.getElementById(id);if(el)el.checked=false;}
      await stopFt8Tx();
      // Jedna potvrda po alarmu, bez dva uzastopna popup prozora.
      alert('PREVISOK SWR: '+Number(d.fault).toFixed(2)+':1 (granica 1.40:1)!\nPredaja i CW makro su prekinuti.\nProvjeri antenu i prilagodbu.\nOK = potvrdi alarm i pokušaj otključati TX.');
      const reset=await fetch('/api/swr/reset',{method:'POST'});
      if(!reset.ok){const info=await reset.json();console.warn('SWR blokada ostaje aktivna:',info.error||reset.status);}
    }
  }catch(e){}
}
checkSWR();setInterval(checkSWR,750);
</script></body></html>''' 

LOG_PAGE = '''<!doctype html><html lang="hr"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>IC-7300 · QSO LOG</title>\n<style>:root{color-scheme:dark}*{box-sizing:border-box}body{font:14px system-ui,Arial;background:#10141a;color:#e6edf3;margin:0;padding:20px}.top{display:flex;gap:15px;align-items:center;flex-wrap:wrap;margin-bottom:18px}h2{margin:0;color:#f5a524}.panel{background:#1a212b;padding:16px;border-radius:12px}input{background:#10141a;border:1px solid #425064;border-radius:5px;color:#e6edf3;padding:7px;font:inherit}#search{min-width:240px}button{background:#2d5279;color:white;border:0;border-radius:6px;padding:8px 12px;cursor:pointer}button:hover{background:#386b9d}.tablewrap{overflow:auto;max-height:75vh}table{border-collapse:collapse;width:100%;white-space:nowrap}th{position:sticky;top:0;background:#273446;color:#f5a524;text-align:left;z-index:1}td,th{padding:9px 11px;border-bottom:1px solid #354050}tr:nth-child(even){background:#202b37}tr:hover{background:#304053}.edit{background:#b8791c;color:#fff}.delete{background:#9b3038;margin-left:8px}.delete:hover{background:#bb3c46}.modal{position:fixed;inset:0;background:#000a;display:none;align-items:center;justify-content:center;padding:16px}.dialog{background:#202b37;border:1px solid #516070;border-radius:12px;padding:22px;max-width:650px;width:100%;max-height:90vh;overflow:auto}.fields{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin:18px 0}.fields label{display:flex;flex-direction:column;gap:5px;color:#b8c8d9}.fields input{width:100%}.actions{display:flex;justify-content:flex-end;gap:10px}#status{color:#8ccda1}
/* Kompaktni QSO LOG: ista maksimalna sirina kao glavni ICweb (1000 px). */
body{max-width:1000px;margin:0 auto;padding:10px 8px;font-size:12px}
.panel{padding:10px 8px}
.top{gap:8px;margin-bottom:10px}
.top h2{font-size:17px}
#search{min-width:170px;width:225px;max-width:100%}
.top input{padding:5px 7px}
.tablewrap{max-height:78vh;overflow:auto}
table{width:100%;table-layout:auto;font-size:12px}
th,td{padding:5px 4px;white-space:nowrap}
th:first-child,td:first-child{padding-left:5px;padding-right:3px}
th:last-child,td:last-child{padding-left:3px;padding-right:3px}
td:last-child{white-space:nowrap}
td:last-child button{padding:4px 6px;font-size:11px}
.delete{margin-left:3px}
@media(max-width:700px){body{padding:6px 4px}.panel{padding:7px 5px}th,td{padding:4px 3px}}
</style></head><body>\n<div class="panel"><div class="top"><h2>IC-7300 · QSO LOG</h2><input id="search" placeholder="Search callsign, name, QTH…" oninput="render()"><button onclick="load()">Refresh</button><span id="count"></span><span id="status"></span></div><div class="tablewrap"><table><thead><tr><th>#</th><th>Date</th><th>UTC</th><th>Callsign</th><th>Band</th><th>MHz</th><th>Mode</th><th>RSTs</th><th>RSTr</th><th>Name</th><th>QTH</th><th></th></tr></thead><tbody id="rows"></tbody></table></div></div>\n<div class="modal" id="modal"><div class="dialog"><h2>Edit QSO</h2><div class="fields" id="fields"></div><div class="actions"><button onclick="closeEdit()">Odustani</button><button class="edit" id="save" onclick="saveEdit()">SAVE promjene</button></div><p id="error" style="color:#ff9d91"></p></div></div>\n<script>\nlet data=[], current=-1;const $=id=>document.getElementById(id);const cols=[\'QSO_DATE\',\'TIME_ON\',\'CALL\',\'BAND\',\'FREQ\',\'MODE\',\'RST_SENT\',\'RST_RCVD\',\'NAME\',\'QTH\'];const names=[\'Date YYYYMMDD\',\'UTC HHMMSS\',\'Callsign\',\'Band\',\'Frekvencija MHz\',\'Mode\',\'RSTsend\',\'RSTrecv\',\'Name\',\'QTH\'];const limits=[8,6,10,8,16,12,3,3,10,15];\nfunction td(tr,value){const cell=document.createElement(\'td\');cell.textContent=value||\'\';tr.appendChild(cell)}\nfunction render(){const q=$(\'search\').value.toLowerCase();const tbody=$(\'rows\');tbody.replaceChildren();let shown=0;data.forEach((_,j)=>{const i=data.length-1-j;const r=data[i];if(q&&!Object.values(r).some(v=>String(v).toLowerCase().includes(q)))return;shown++;const tr=document.createElement(\'tr\');td(tr,String(i+1));cols.forEach(k=>{let value=r[k]||'';if(k==='QSO_DATE'&&/^\\d{8}$/.test(value)){value=value.slice(6,8)+'/'+value.slice(4,6)+'/'+value.slice(0,4)}td(tr,value)});const cell=document.createElement(\'td\');const btn=document.createElement(\'button\');btn.className=\'edit\';btn.textContent=\'Edit\';btn.onclick=()=>edit(i);cell.appendChild(btn);const del=document.createElement('button');del.className='delete';del.textContent='Delete';del.onclick=()=>deleteQSO(i);cell.appendChild(del);tr.appendChild(cell);tbody.appendChild(tr)});$(\'count\').textContent=shown+\' / \'+data.length+\' QSO\'}\nasync function load(){try{const r=await fetch(\'/api/log/entries\',{cache:\'no-store\'});const d=await r.json();if(!r.ok||!d.ok)throw Error(d.err||\'Greška čitanja\');data=d.records;render();$(\'status\').textContent=\'\'}catch(e){$(\'status\').textContent=e.message}}\nfunction edit(i){current=i;$(\'fields\').replaceChildren();cols.forEach((k,j)=>{const label=document.createElement(\'label\');label.textContent=names[j];const inp=document.createElement(\'input\');inp.id=\'field_\'+k;inp.maxLength=limits[j];inp.value=data[i][k]||\'\';label.appendChild(inp);$(\'fields\').appendChild(label)});$(\'error\').textContent=\'\';$(\'modal\').style.display=\'flex\'}\nfunction closeEdit(){$(\'modal\').style.display=\'none\';current=-1}\nasync function deleteQSO(i){const r=data[i];if(!r)return;const label=(r.CALL||'?')+' / '+(r.QSO_DATE||'')+' '+(r.TIME_ON||'')+' UTC';if(!confirm('Trajno obrisati QSO '+label+'? Prije brisanja izrađuje se .adi.bak kopija.'))return;try{const res=await fetch('/api/log/entries/'+i,{method:'DELETE'});const d=await res.json();if(!res.ok||!d.ok)throw Error(d.err||'Greška brisanja');await load();$('status').textContent='QSO obrisan (backup .adi.bak)'}catch(e){$('status').textContent=e.message}}
async function saveEdit(){if(current<0)return;const fields={};cols.forEach(k=>fields[k]=$(\'field_\'+k).value);$(\'save\').disabled=true;try{const r=await fetch(\'/api/log/entries/\'+current,{method:\'PUT\',headers:{\'Content-Type\':\'application/json\'},body:JSON.stringify({fields})});const d=await r.json();if(!r.ok||!d.ok)throw Error(d.err||\'Greška spremanja\');closeEdit();await load();$(\'status\').textContent=\'Promjene spremljene u ADIF (backup .adi.bak)\'}catch(e){$(\'error\').textContent=e.message}finally{$(\'save\').disabled=false}}\nload();\n</script></body></html>'''

CW_PAGE = r"""<!DOCTYPE html>
<html lang="hr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>IC-7300 CW console</title>
<style>
:root{--bg:#0d1117;--panel:#161b22;--line:#2d3748;--txt:#dbe4ee;--dim:#7d8aa0;--grn:#3fb950;--red:#f85149}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--txt);font-family:Segoe UI,Roboto,Arial,sans-serif;max-width:760px;margin:0 auto;padding:12px}
h1{font-size:18px;margin-bottom:12px;letter-spacing:1px}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:12px;margin-bottom:12px}
.rowlabel{color:var(--dim);font-size:12px;text-transform:uppercase;letter-spacing:1px;margin-bottom:6px}
.grid{display:flex;flex-wrap:wrap;gap:5px}
button{background:#1c2430;color:var(--txt);border:1px solid var(--line);border-radius:8px;padding:10px 14px;font-size:14px;cursor:pointer}
button:hover{border-color:#58a6ff}
button:active{transform:scale(.95)}
button.on{background:#123a24;border-color:var(--grn);color:var(--grn);font-weight:bold}
button.small{padding:6px 10px;font-size:12px}
button.warn{border-color:var(--red);color:#ffb3ae}
input[type=text]{width:100%;background:#0a0e14;border:1px solid var(--line);border-radius:8px;color:#f5a623;
 font-family:Consolas,monospace;font-size:18px;padding:10px 12px;letter-spacing:1px}
#macroinputs{display:grid;grid-template-columns:1fr;gap:5px;margin-top:8px}
#macroinputs input{background:#0a0e14;border:1px solid var(--line);border-radius:8px;color:var(--txt);
 padding:8px 10px;font-family:monospace;font-size:14px}
#stat{font-size:12px;color:var(--dim);margin-top:10px;font-family:monospace}
.row{display:flex;gap:6px;margin-top:8px}
.row input{flex:1}
</style>
</head>
<body>
<div style="display:flex;align-items:center;justify-content:space-between;gap:12px;margin-bottom:12px"><h1 style="margin-bottom:0">IC-7300 <span style="color:var(--dim)">CW CONSOLE</span></h1><button onclick="window.open('/','_blank')" style="background:#23517a;font-weight:700">Save QSO</button></div>

<div class="panel">
  <div class="rowlabel">Filter</div>
  <div class="grid" id="filts"></div>
</div>

<div class="panel">
  <div class="rowlabel">CW makronaredbe (klik = predaja)</div>
  <div class="row" style="align-items:center"><span style="font-size:12px;color:var(--dim)">Callsign:</span><input id="callsign" placeholder="Call" maxlength="12" style="flex:0 0 130px;padding:5px 8px;border-radius:8px;border:1px solid var(--line);background:#0a0e14;color:#f5a623;font-family:monospace;font-size:13px"><span style="font-size:12px;color:var(--dim);margin-left:8px">RST:</span><input id="rst" placeholder="599" maxlength="6" style="flex:0 0 70px;padding:5px 8px;border-radius:8px;border:1px solid var(--line);background:#0a0e14;color:#f5a623;font-family:monospace;font-size:13px"></div>
  <div class="grid" id="macros"></div>
  <div class="row">
    <button class="small" onclick="toggleEdit()">Edit macros</button>
    <button class="small warn" onclick="send('cw_stop')">Stop CW / TX</button>
  </div>
  <div id="macroedit" style="display:none">
    <div id="macroinputs"></div>
    <button class="small" style="margin-top:6px" onclick="saveMacros()">Save macros</button>
  </div>
</div>

<div class="panel">
  <div class="rowlabel">Direct CW text</div>
  <div class="row">
    <input type="text" id="cwtext" placeholder="Direct CW text input... K" autocomplete="off">
    <button onclick="sendText()">TX</button>
  </div>
</div>

<div id="stat">connecting...</div>

<script>
const $ = id => document.getElementById(id);
let ws = null, MACROS = ['','','','','','','','','','','','','','',''];

function send(k, v = null){ if(ws && ws.readyState === 1) ws.send(JSON.stringify({k, v})); }

// --- filteri ---
[1,2,3].forEach(f => {
  const b = document.createElement('button');
  b.textContent = 'FIL' + f; b.id = 'f' + f; b.style.flex = '1';
  b.onclick = () => send('filter', f);
  $('filts').appendChild(b);
});

// --- makroi ---
let MNAMES = ['M1','M2','M3','M4','M5','M6','M7','M8','M9','M10','M11','M12','M13','M14','M15'];
function cwSub(t){ return t.replace(/\(call\)/g, ($('callsign').value || '').trim().toUpperCase())
                         .replace(/\(rst\)/g, (($('rst') || {value:''}).value || '').trim().toUpperCase()); }
function build(){
  const box = $('macros'); box.innerHTML = '';
  MACROS.forEach((t, i) => {
    const b = document.createElement('button');
    b.className = 'small'; b.style.flex = '1';
    b.textContent = MNAMES[i] + (t ? ' ·' : '');
    b.title = MNAMES[i] + ': ' + (t || '(prazno)');
    b.onclick = () => { if (t) send('cw', cwSub(t)); };
    b.oncontextmenu = ev => { ev.preventDefault();
      const n = (prompt('New macro name ' + MNAMES[i] + ' (max 8 char):', MNAMES[i]) || '').trim().slice(0, 8);
      if (n) { MNAMES[i] = n; saveMacros(); } };
    box.appendChild(b);
  });
}
function toggleEdit(){
  const ed = $('macroedit');
  ed.style.display = ed.style.display === 'none' ? 'block' : 'none';
  const box = $('macroinputs'); box.innerHTML = '';
  MACROS.forEach((t, i) => {
    const inp = document.createElement('input');
    inp.value = t; inp.maxLength = 1000;
    inp.placeholder = 'M' + (i + 1) + ' (max 1000 characters)';
    inp.oninput = () => MACROS[i] = inp.value;
    box.appendChild(inp);
  });
}
async function saveMacros(){
  try{
    const r=await fetch('/api/macros',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({macros:MACROS,names:MNAMES})});
    const d=await r.json();
    if(!r.ok||!d.ok)throw Error(d.err||'Spremanje nije uspjelo');
    const check=await fetch('/api/macros',{cache:'no-store'});
    if(!check.ok)throw Error('Ne mogu potvrditi spremljene makroe');
    const saved=await check.json();
    if(JSON.stringify(saved.macros)!==JSON.stringify(MACROS))throw Error('Provjera spremljenih makroa nije uspjela');
    $('macroedit').style.display='none';build();
  }catch(e){alert('CW makroi: '+e.message);}
}
fetch('/api/macros').then(r => r.json()).then(d => {
  MACROS = (d.macros || []).concat(['','','','','','','','','','','','','','','']).slice(0,15);
  if (d.names) MNAMES = (d.names || []).concat(['M1','M2','M3','M4','M5','M6','M7','M8','M9','M10','M11','M12','M13','M14','M15']).slice(0,15);
  build(); });

// --- direktni tekst ---
function sendText(){
  const el = $('cwtext');
  if (el.value.trim()) send('cw', cwSub(el.value));
  el.value = ''; el.focus();
}
$('cwtext').addEventListener('keydown', e => { if (e.key === 'Enter') sendText(); });

// --- websocket: stanje radija (isto kao index.html) ---
function connect(){
  const proto = location.protocol === 'https:' ? 'wss' : 'ws';
  ws = new WebSocket(proto + '://' + location.host + '/ws');
  ws.onopen = () => $('stat').textContent = 'LINK OK';
  ws.onclose = () => { $('stat').textContent = 'LINK disconnected - connecting...'; setTimeout(connect, 2000); };
  ws.onmessage = e => {
    if (typeof e.data !== 'string') return;              // binarno: waterfall/audio
    try {
      const d = JSON.parse(e.data);
      if (d.filt !== undefined) [1,2,3].forEach(f => $('f' + f).classList.toggle('on', d.filt === f));
      $('stat').textContent = 'LINK OK · mod ' + (d.mode !== undefined ? d.mode : '')
        + ' · FIL' + (d.filt !== undefined ? d.filt : '')
        + (d.ptt ? ' · TX' : '');
    } catch (x) {}
  };
}
connect();
</script>
</body>
</html>
"""


INDEX_HTML = r"""<!doctype html>
<html lang="hr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>IC-7300 Web</title>
<style>
:root{--bg:#10141a;--card:#1a212b;--fg:#e6edf3;--mut:#7d8a99;--acc:#f5a524;--on:#2ea043;--tx:#e5484d}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:14px system-ui,sans-serif;padding:8px;max-width:1000px;margin:auto}
.card{background:var(--card);border-radius:8px;padding:8px;margin-bottom:6px}
header{display:flex;justify-content:space-between;color:var(--mut);font-size:13px;margin-bottom:4px}
#freq{font:600 clamp(22px,5.5vw,38px) ui-monospace,Consolas,monospace;color:var(--acc);text-align:center;user-select:none;letter-spacing:1px}
#freq span{cursor:ns-resize;padding:0 1px}#freq span:hover{background:#ffffff14;border-radius:4px}
#freq .dot{cursor:default;padding:0}
.row{display:flex;flex-wrap:wrap;gap:4px;margin:2px 0}
button{background:#2a3441;color:var(--fg);border:0;border-radius:5px;padding:4px 8px;font-size:12.5px;cursor:pointer}
button:hover{background:#344255}button.on{background:var(--on)}button.sel{background:var(--acc);color:#000}
#ptt,#pttToggle{flex:1;padding:10px;font-size:16px;font-weight:700;touch-action:none}#ptt.on,#pttToggle.on{background:var(--tx)}
.sl{display:grid;grid-template-columns:56px 1fr 40px;gap:6px;align-items:center;margin:3px 0;font-size:12.5px}
input[type=range]{-webkit-appearance:none;appearance:none;width:100%;height:16px;background:transparent;cursor:pointer}
input[type=range]::-webkit-slider-runnable-track{height:6px;border-radius:3px;background:linear-gradient(90deg,var(--on) var(--fill,50%),#3a4553 var(--fill,50%))}
input[type=range]::-webkit-slider-thumb{-webkit-appearance:none;appearance:none;width:14px;height:14px;margin-top:-4px;border-radius:50%;background:#e6edf3;border:2px solid var(--on)}
input[type=range]::-moz-range-track{height:6px;border-radius:3px;background:#3a4553}
input[type=range]::-moz-range-progress{height:6px;border-radius:3px;background:var(--on)}
input[type=range]::-moz-range-thumb{width:12px;height:12px;border-radius:50%;background:#e6edf3;border:2px solid var(--on)}
.meter{height:10px;background:#0b0f14;border-radius:4px;overflow:hidden}.meter div{height:100%;background:linear-gradient(90deg,#2ea043,#f5a524 60%,#e5484d);width:0}
.grid{display:grid;grid-template-columns:minmax(0,1.25fr) minmax(0,.85fr) minmax(0,.9fr) 160px;gap:6px}@media(max-width:820px){.grid{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:500px){.grid{grid-template-columns:1fr}}
#vfoWheel{height:116px;width:116px;margin:5px auto 7px;border-radius:50%;border:5px solid #3b4655;background:repeating-conic-gradient(from var(--vfo-angle,0deg),#4b5a6b 0deg 3deg,#1c2530 3deg 12deg);box-shadow:inset 0 0 0 17px #242f3c,0 3px 9px #0008;touch-action:none;cursor:grab;user-select:none;position:relative}
#vfoWheel:active{cursor:grabbing}#vfoWheel:after{content:"VFO";position:absolute;inset:30px;border-radius:50%;display:grid;place-items:center;background:#101820;color:var(--acc);font-weight:700;font-size:12px;letter-spacing:1px;border:2px solid #566375}
#vfoStep{width:100%;background:#0b0f14;color:var(--fg);border:1px solid #3b4655;border-radius:4px;padding:4px;font-size:12px}#vfoStatus{text-align:center;font-size:11px;color:var(--mut)}
/* Kompaktni mjerni instrumenti u retku AUDIO/MIC/VOLUME. */
.audioMeters{display:flex;align-items:center;justify-content:space-between;gap:10px;min-width:0}
.metersInline{display:flex;align-items:center;gap:9px;flex:1;justify-content:flex-end;min-width:0}
.miniMeter{display:grid;grid-template-columns:auto minmax(25px,1fr) 48px;align-items:center;gap:4px;min-width:85px;flex:1;font-size:11px}
.miniMeter .meter{height:9px}.miniMeter span:last-child{text-align:right;font-size:10px}
@media(max-width:780px){.audioMeters{flex-wrap:wrap}.metersInline{width:100%;flex-basis:100%}}
/* Četiri neovisne kartice: MODE, SLIDERS, VFO, ROTATOR. */
.grid{grid-template-columns:minmax(0,1.25fr) minmax(0,.95fr) 160px 160px}
@media(max-width:820px){.grid{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:500px){.grid{grid-template-columns:1fr}}
#rotWheel{height:116px;width:116px;margin:5px auto 7px;border-radius:50%;border:5px solid #3b4655;background:repeating-conic-gradient(from 0deg,#586878 0deg 2deg,#1c2530 2deg 30deg);box-shadow:inset 0 0 0 14px #242f3c,0 3px 9px #0008;cursor:crosshair;touch-action:none;user-select:none;position:relative}
#rotWheel:after{content:attr(data-az);position:absolute;inset:26px;border-radius:50%;display:grid;place-items:center;background:#101820;color:#4ce1bb;font-weight:700;font-size:19px;border:2px solid #566375}
#rotWheel:before{content:none}
/* Oznake kompasa i pokazivac stvarnog polozaja, ne ciljnog azimuta. */
.rotDir{position:absolute;z-index:3;font:700 12px Consolas,monospace;color:#e3edf6;pointer-events:none;text-shadow:0 1px 2px #000}
.rotN{top:3px;left:50%;transform:translateX(-50%);color:#4ce1bb}
.rotS{bottom:2px;left:50%;transform:translateX(-50%)}
.rotE{right:5px;top:50%;transform:translateY(-50%)}
.rotW{left:5px;top:50%;transform:translateY(-50%)}
#rotNeedle{position:absolute;inset:0;z-index:1;pointer-events:none;transform:rotate(0deg);transform-origin:center;transition:transform .4s linear}
#rotNeedle:before{content:"";position:absolute;left:calc(50% - 3px);top:13px;width:6px;height:20px;background:#ffb44e;clip-path:polygon(50% 0,100% 100%,0 100%);filter:drop-shadow(0 1px 2px #000)}
#rotNeedle:after{content:none}
#rotWheel.rotOffline #rotNeedle{opacity:0}
#rotWheel:after{z-index:2;pointer-events:none}
#rotControls input{width:51px;min-width:0;text-align:center;background:#0b0f14;border:1px solid #3b4655;border-radius:4px;color:#f5a524;padding:3px;font-size:12px}
#rotControls .row{justify-content:center;align-items:center;gap:3px;flex-wrap:nowrap}#rotControls button{padding:4px 6px;font-size:11px}
#rotStatus{font-size:10px;color:#a6b2bf;line-height:1.2;margin-top:3px}
h4{margin:0 0 4px;color:var(--mut);font-weight:500;font-size:11px;text-transform:uppercase}
canvas{display:block;background:#0b0f14}
</style></head><body>
<header><b>IC-7300 web remote server by 9a3zi - ICweb v3.0 beta</b><span><span id="splitb" style="color:#e5484d;font-weight:700;display:none">SPLIT · </span><span id="st">○ connecting…</span></span></header>

<div class="card"><div id="freq"></div>
<div id="txf" style="text-align:center;color:#e5484d;font:700 15px ui-monospace,monospace;display:none;margin-top:-2px;cursor:pointer" title="Klik = ponovno ocitaj TX frekvenciju"></div>
<div class="row"><input id="fin" placeholder="MHz, ex. 14.074" style="flex:1;padding:5px 8px;border-radius:5px;border:0;background:#0b0f14;color:var(--fg);font-size:13px">
<button onclick="goto()"> >>> </button>
<button id="vfoA" onclick="tx('vfo','A')">A</button><button id="vfoB" onclick="tx('vfo','B')">B</button>
<button onclick="tx('vfo','X')">A⇄B</button><button onclick="tx('vfo','EQ')">A=B</button></div>
<div class="row" id="bands"></div></div>

<div class="card"><canvas id="cv" width="475" height="85" style="width:100%;border-radius:6px;cursor:crosshair"></canvas>
<div id="scopeLabel" style="color:var(--mut);font-size:12px"></div><div class="row" id="spans" style="align-items:center"></div>
<div class="row" style="align-items:center;color:var(--mut)">Down <input type="range" id="flo" min="0" max="120" value="20" style="width:90px"> Up <input type="range" id="fhi" min="40" max="160" value="120" style="width:90px"><button type="button" onclick="shutdownPC()" style="background:#903b40;color:#fff;font-weight:700;margin-left:auto">SHUTDOWN PC</button></div></div>

<div class="card" style="padding:6px 8px"><div class="audioMeters">
<div class="row" style="align-items:center;margin:0;flex-wrap:nowrap;min-width:0"><button id="aud">🔇 Audio</button><button id="micbtn" type="button">🎤 MIC OFF</button>
<span style="font-size:12px">Volume</span><input type="range" id="vol" min="0" max="200" value="100" style="width:105px;flex:0 1 105px"><span id="mic" style="color:var(--mut);font-size:11px"></span></div>
<div class="metersInline"><div class="miniMeter"><span>S</span><div class="meter"><div id="m_s"></div></div><span id="t_s"></span></div>
<div class="miniMeter"><span>PWR</span><div class="meter"><div id="m_p"></div></div><span id="t_p"></span></div>
<div class="miniMeter"><span>SWR</span><div class="meter"><div id="m_w"></div></div><span id="t_w"></span></div><div class="miniMeter" id="y_alc_meter" style="display:none"><span>ALC</span><div class="meter"><div id="m_a"></div></div><span id="t_a"></span></div><span id="y_hi_swr" style="color:#e5484d;font-size:11px"></span></div></div></div>

<div class="grid">
<div class="card"><h4>Mode</h4><div class="row" id="modes"></div><div class="row"><button type="button" onclick="window.open('/ft8','_blank')" style="background:#23517a;font-weight:700">FT8</button><button type="button" onclick="window.open('/ft4','_blank')" style="background:#23517a;font-weight:700">FT4</button></div>
<h4 id="filterTitle" style="margin-top:10px">Filter</h4><div class="row" id="filts"></div>
<div id="widthPanel" hidden><div class="row"><select id="widthSelect" onchange="if(this.value!=='')tx('width',Number(this.value))" style="background:#0b0f14;color:var(--fg);padding:5px"></select><button id="narrowBtn" onclick="tx('narrow',S.narrow?0:1)">NAR</button></div><small id="widthInfo"></small></div>
<h4 style="margin-top:10px">Functions</h4><div class="row" id="tog"></div>
<div class="row" id="pre"></div></div>

<div class="card" id="sliders"></div>
<div class="card" style="text-align:center"><h4>VFO Tuning</h4>
<div id="vfoWheel" title="hold the left mouse button and move in a circle to select"></div>
<select id="vfoStep" aria-label="Frequency adjustment step"><option value="10">10 Hz</option><option value="100">100 Hz</option><option value="1000" selected>1 kHz</option><option value="10000">10 kHz</option></select>
<div id="vfoStatus">Step 1 kHz</div></div>
<div class="card" style="text-align:center"><h4>Rotator · RAK</h4><div id="rotWheel" class="rotOffline" data-az="---°" title="Strelica pokazuje stvarni azimut rotora"><span class="rotDir rotN">N</span><span class="rotDir rotE">E</span><span class="rotDir rotS">S</span><span class="rotDir rotW">W</span><span id="rotNeedle"></span></div>
<div id="rotControls"><div class="row"><input id="rotTarget" type="number" min="0" max="359" value="270" aria-label="Željeni azimut"><span>°</span><button id="rotGo" type="button">GO</button><button id="rotStop" type="button" style="background:#903b40">STOP</button></div><div id="rotSafety" style="font:10px Consolas,monospace;color:#e5b45a;line-height:1.3;margin-top:3px">MONITOR: ACTIVE</div><div class="row" style="justify-content:center"><button id="rotReset" type="button" style="background:#60512b">RESET SAFETY</button></div></div></div>
</div>

<div class="card"><h4></h4>
<div class="row" style="align-items:center"><span style="font-size:12px;color:var(--mut)">Callsign:</span><input id="callsign" placeholder="Call" maxlength="10" autocomplete="off" style="flex:0 0 10ch;width:10ch;min-width:0;padding:5px 3px;border-radius:5px;border:0;background:#0b0f14;color:#f5a623;font-family:ui-monospace,monospace;font-size:13px"><span style="font-size:12px;color:var(--mut);margin-left:8px">RSTsend→:</span><input id="rst" placeholder="599" maxlength="3" autocomplete="off" title="Poslani raport (makroi (rst) povlače ovaj)" style="flex:0 0 3.8ch;width:3.8ch;min-width:0;padding:5px 2px;border-radius:5px;border:0;background:#0b0f14;color:#f5a623;font-family:ui-monospace,monospace;font-size:13px"><span style="font-size:12px;color:var(--mut);margin-left:6px">RSTrecv←:</span><input id="rstrcv" placeholder="599" maxlength="3" autocomplete="off" title="Primljeni raport" style="flex:0 0 3.8ch;width:3.8ch;min-width:0;padding:5px 2px;border-radius:5px;border:0;background:#0b0f14;color:#f5a623;font-family:ui-monospace,monospace;font-size:13px"><span style="font-size:12px;color:var(--mut);margin-left:6px">Name:</span><input id="qsoname" maxlength="10" autocomplete="off" style="flex:0 0 105px;min-width:0;padding:5px 8px;border-radius:5px;border:0;background:#0b0f14;color:#f5a623;font-family:ui-monospace,monospace;font-size:13px"><span style="font-size:12px;color:var(--mut);margin-left:6px">QTH:</span><input id="qth" maxlength="15" autocomplete="off" style="flex:0 0 145px;min-width:0;padding:5px 8px;border-radius:5px;border:0;background:#0b0f14;color:#f5a623;font-family:ui-monospace,monospace;font-size:13px"><button id="savebtn" onclick="saveQSO()">SAVE</button><button onclick="window.open('/log','_blank')" style="margin-left:22px;background:#23517a;font-weight:700">LOG</button><button onclick="window.open('/cw','_blank')" style="background:#23517a;font-weight:700">CW console</button></div>
<div class="row" style="align-items:center"><span style="font-size:12px;color:var(--mut)">My call:</span><input id="mycall" placeholder="Call" maxlength="12" autocomplete="off" onchange="saveMy()" style="flex:0 0 110px;padding:5px 8px;border-radius:5px;border:0;background:#0b0f14;color:#f5a623;font-family:ui-monospace,monospace;font-size:13px"><span style="font-size:12px;color:var(--mut);margin-left:8px">My loc:</span><input id="grid" placeholder="JN85" maxlength="8" autocomplete="off" onchange="saveMy()" style="flex:0 0 70px;padding:5px 8px;border-radius:5px;border:0;background:#0b0f14;color:#f5a623;font-family:ui-monospace,monospace;font-size:13px"></div>
<div class="row" id="macros"></div>
<div class="row"><button onclick="toggleEdit()">Edit macro</button>
<span style="font-size:12px;color:var(--mut)">CW MONITOR</span>
<button id="cwmonbtn" type="button" onclick="toggleCWMonitor()">ON</button>
<label style="font-size:12px">Hz <input id="cwmonhz" type="number" min="400" max="1000" step="50" value="650" style="width:65px" onchange="saveCWMonitor()"></label>
<label style="font-size:12px">Vol <input id="cwmonvol" type="range" min="0" max="100" value="30" oninput="saveCWMonitor()" style="width:85px"></label>
<span id="cwmonpct" style="font-size:12px">30%</span>
</div>
<div id="medit" style="display:none">
<div id="minp" style="display:grid;gap:4px;margin:6px 0"></div>
<button onclick="saveMacros()">Save macros</button></div>
<h4 style="margin-top:10px"></h4>
<div class="row"><input id="cwtxt" placeholder="Direct cw text input ..." autocomplete="off"
 style="flex:1;padding:5px 8px;border-radius:5px;border:0;background:#0b0f14;color:var(--fg);font-family:ui-monospace,monospace;font-size:13px">
<button onclick="sendCW()">TX</button></div>
</div>
</div>

<div class="row"><button id="ptt">PTT (hold)</button><button id="pttToggle">PTT (toggle)</button><button onclick="tx('tuner',2)">TUNE</button>
<button style="background:var(--tx);font-weight:700" onclick="tx('cw_stop')">STOP TX</button>
<button onclick="if(confirm('Isključiti '+(S.model||'radiostanicu')+'?'))tx('powerbtn',0)">POWER OFF</button>
<button onclick="tx('powerbtn',1)" title="Radi samo ako je radio u standbyu (isključen preko softvera, ne na tipku)">POWER ON</button></div>

<script>
const S={};let ws;const $=id=>document.getElementById(id);
const BANDS=[['160',1840000],['80',3700000],['60',5357000],['40',7100000],['30',10120000],['20',14200000],['17',18100000],['15',21200000],['12',24900000],['10',28400000],['6',50150000],['4',70100000]];
const MODES=['LSB','USB','CW','CW-R','AM','FM','RTTY'];
const YTOG=[['y_anf','ANF / DNF'],['y_dnr','DNR'],['y_cont','CONT'],['y_nb','NB'],['y_notch','NOTCH']];
const TOG=[['nb','NB'],['nr','NR'],['anf','ANF'],['att','ATT 20dB'],['split','SPLIT'],['tuner','TUNER']];
const PCT=['af','rf','sql','power'];   // ovi se prikazuju 0-100 (radi vrijednost / 2.55)
const SL=[['af','AF',0,255,0],['rf','RF',0,255,255],['sql','SQL',0,255,0],['power','TX power',0,255,0],['cwspd','CW speed',4,48,20]];
const PRE=[[0,'PRE OFF'],[1,'P.AMP1'],[2,'P.AMP2']];
const tx=(k,v=null)=>ws&&ws.readyState==1&&ws.send(JSON.stringify({k,v}));
function setFill(el){const mn=+el.min||0,mx=+el.max||100;
  el.style.setProperty('--fill',((el.value-mn)/(mx-mn)*100)+'%')}
addEventListener('input',e=>{if(e.target.type==='range')setFill(e.target)});

// frekvencija: klik gore/dolje ili kotačić na znamenci
const PL=[1e8,1e7,1e6,1e5,1e4,1e3,100,10,1];
PL.forEach((p,i)=>{
  const s=document.createElement('span');s.dataset.p=p;s.id='d'+i;$('freq').appendChild(s);
  if(i==2||i==5){const d=document.createElement('span');d.className='dot';d.textContent='.';$('freq').appendChild(d)}
  const step=dir=>tx('freq',Math.max(30000,(S.freq||0)+dir*p));
  s.onclick=e=>step(e.offsetY<s.offsetHeight/2?1:-1);
  s.onwheel=e=>{e.preventDefault();step(e.deltaY<0?1:-1)};
});
function goto(){const v=parseFloat($('fin').value.replace(',','.'));if(v>0)tx('freq',Math.round(v*1e6))}
$('fin').onkeydown=e=>{if(e.key=='Enter')goto()};

// VFO kotač: relativno pomicanje, bez slanja previše CI-V naredbi.
const vfoWheel=$('vfoWheel'),vfoStep=$('vfoStep');
let rotTarget=270,rotDrag=null;
let vfoPending=null,vfoTimer=null,vfoDrag=null,vfoAccum=0;
vfoStep.value=localStorage.getItem('icweb_vfo_step')||'1000';
function vfoLabel(){ $('vfoStatus').textContent='Step '+vfoStep.options[vfoStep.selectedIndex].text; }
vfoStep.onchange=()=>{localStorage.setItem('icweb_vfo_step',vfoStep.value);vfoLabel()};vfoLabel();
function vfoFlush(){
  vfoTimer=null;
  if(vfoPending!==null&&ws&&ws.readyState===1){tx('freq',vfoPending);vfoPending=null;}
}
function vfoTune(n){
  if(!Number.isFinite(S.freq)||!S.freq)return;
  const base=vfoPending===null?S.freq:vfoPending;
  const f=Math.max(30000,Math.min(S.model==='FT-991A'?470000000:74999999,base+n*Number(vfoStep.value)));
  vfoPending=Math.round(f);
  if(vfoTimer===null)vfoTimer=setTimeout(vfoFlush,65);
}
vfoWheel.addEventListener('wheel',e=>{e.preventDefault();const n=e.deltaY<0?1:-1;vfoAngle=(vfoAngle+n*15)%360;vfoRotate();vfoTune(n)},{passive:false});
// Kružno upravljanje: kut miša oko središta kotača; 24 koraka po krugu.
let vfoAngle=0;
function vfoPointerAngle(e){
  const r=vfoWheel.getBoundingClientRect();
  return Math.atan2(e.clientY-(r.top+r.height/2),e.clientX-(r.left+r.width/2));
}
function vfoRotate(){vfoWheel.style.setProperty('--vfo-angle',vfoAngle+'deg');}
vfoWheel.addEventListener('pointerdown',e=>{
  if(e.button!==0)return;
  vfoDrag={id:e.pointerId,angle:vfoPointerAngle(e)};
  vfoAccum=0;
  vfoWheel.setPointerCapture(e.pointerId);e.preventDefault();
});
vfoWheel.addEventListener('pointermove',e=>{
  if(!vfoDrag||e.pointerId!==vfoDrag.id)return;
  const angle=vfoPointerAngle(e);
  // Normalizacija prijelaza preko -180 / +180 stupnjeva.
  let delta=angle-vfoDrag.angle;
  if(delta>Math.PI)delta-=2*Math.PI;
  if(delta<-Math.PI)delta+=2*Math.PI;
  vfoDrag.angle=angle;
  vfoAngle=(vfoAngle+delta*180/Math.PI)%360;
  vfoRotate();
  vfoAccum+=delta;
  const n=Math.trunc(vfoAccum/(Math.PI/12));
  if(n){vfoAccum-=n*(Math.PI/12);vfoTune(n);}
});
function vfoEnd(e){if(vfoDrag&&e.pointerId===vfoDrag.id){vfoDrag=null;vfoAccum=0;}}
vfoWheel.addEventListener('pointerup',vfoEnd);
vfoWheel.addEventListener('pointercancel',vfoEnd);
// PC se gasi samo nakon dvostruke potvrde i provjere tajnog kljuca na serveru.
async function shutdownPC(){
  if(!confirm('Shut down remote PC? (Did You '+(S.model||'radio')+' POWER OFF?)'))return;
  const key=prompt('Write key for SHUTDOWN PC:');
  if(!key)return;
  if(!confirm('LAST CONFIRM: Really power OFF PC?'))return;
  try{
    const r=await fetch('/api/pc/shutdown',{
      method:'POST',headers:{'Content-Type':'application/json'},
      credentials:'same-origin',cache:'no-store',body:JSON.stringify({key})
    });
    const d=await r.json();
    if(!r.ok||!d.ok)throw Error(d.err||'Gasenje nije uspjelo');
    alert('Naredba za gasenje Windows PC-a prihvacena.');
  }catch(e){alert('SHUTDOWN PC: '+e.message)}
}
// Zaseban rotator kotačić: klik bira cilj, strelica pokazuje stvarni položaj.
const rotWheel=$('rotWheel');
function setRotTarget(deg){
  rotTarget=((Math.round(deg)%360)+360)%360;
  $('rotTarget').value=rotTarget;
  // Odabir cilja zasad ne pokrece motor.
}
function rotPointer(e){
  const r=rotWheel.getBoundingClientRect();
  const dx=e.clientX-(r.left+r.width/2),dy=e.clientY-(r.top+r.height/2);
  setRotTarget(Math.atan2(dx,-dy)*180/Math.PI);
}
rotWheel.addEventListener('pointerdown',e=>{
  if(e.button!==0)return;
  rotDrag={id:e.pointerId};rotWheel.setPointerCapture(e.pointerId);rotPointer(e);e.preventDefault();
});
rotWheel.addEventListener('pointermove',e=>{if(rotDrag&&rotDrag.id===e.pointerId)rotPointer(e)});
function rotEnd(e){if(rotDrag&&rotDrag.id===e.pointerId)rotDrag=null}
rotWheel.addEventListener('pointerup',rotEnd);
rotWheel.addEventListener('pointercancel',rotEnd);
rotWheel.addEventListener('wheel',e=>{e.preventDefault();setRotTarget(rotTarget+(e.deltaY<0?1:-1))},{passive:false});
$('rotTarget').onchange=()=>setRotTarget(Number($('rotTarget').value)||0);
$('rotGo').onclick=()=>{
  if(S.rot_connected!==true){alert('Nema veze s rotatorom.');return;}
  const target=Number($('rotTarget').value);
  if(!Number.isInteger(target)||target<0||target>359){alert('Azimut mora biti 0-359.');return;}
  tx('rot_go',target);
};
$('rotStop').onclick=()=>tx('rot_stop',1);
$('rotReset').onclick=()=>{if(confirm('RESET SAFETY samo nakon provjere da rotor miruje i da su granice sigurne. Nastaviti?'))tx('rot_reset',1)};

// UI elementi
for(const[b,f]of BANDS){const e=document.createElement('button');e.textContent=b+'m';e.onclick=()=>tx('freq',f);$('bands').appendChild(e)}
MODES.forEach(m=>{const e=document.createElement('button');e.textContent=m;e.id='mode_'+m;e.onclick=()=>tx('mode',m);$('modes').appendChild(e)});
[...TOG,...YTOG].forEach(([k,l])=>{const e=document.createElement('button');e.textContent=l;e.id='tog_'+k;e.onclick=()=>tx(k,S[k]?0:1);$('tog').appendChild(e)});
PRE.forEach(([v,l])=>{const e=document.createElement('button');e.textContent=l;e.id='pre_'+v;e.onclick=()=>tx('preamp',v);$('pre').appendChild(e)});
SL.forEach(([k,l,mn,mx,df])=>{$('sliders').insertAdjacentHTML('beforeend',`<div class="sl"><span>${l}</span><input type="range" id="s_${k}" min="${mn}" max="${mx}" value="${df}"><span id="v_${k}"></span></div>`);
  $('s_'+k).oninput=e=>{const yw=k==='power'&&S.model==='FT-991A';$('v_'+k).textContent=yw?e.target.value+' W':PCT.includes(k)?Math.round(e.target.value/2.55):e.target.value;tx(k,yw?Math.round(+e.target.value*255/100):+e.target.value)}});
document.querySelectorAll('input[type=range]').forEach(setFill);   // pocetna ispuna prema value atributu

// filteri FIL1/2/3
[1,2,3].forEach(f=>{const e=document.createElement('button');e.textContent='FIL'+f;e.id='filt_'+f;
  e.onclick=()=>tx('filter',f);$('filts').appendChild(e)});

// CW makronaredbe M1-M8 + direktni unos
let MACROS=['','','','','','','','','','','','','','',''],MNAMES=['M1','M2','M3','M4','M5','M6','M7','M8','M9','M10','M11','M12','M13','M14','M15'];
// Lokalni Web Audio sidetone prati RTS/DTR key događaje s poslužitelja.
let cwMonitorEnabled=localStorage.getItem('cwmon_enabled')!=='0';
let cwMonitorHz=+(localStorage.getItem('cwmon_hz')||650);
let cwMonitorVol=+(localStorage.getItem('cwmon_vol')||30);
let cwAudioCtx=null,cwOsc=null,cwGain=null;
$('cwmonhz').value=cwMonitorHz;$('cwmonvol').value=cwMonitorVol;
function saveCWMonitor(){
  cwMonitorHz=Math.max(400,Math.min(1000,+$('cwmonhz').value||650));
  cwMonitorVol=Math.max(0,Math.min(100,+$('cwmonvol').value||0));
  $('cwmonhz').value=cwMonitorHz;$('cwmonpct').textContent=cwMonitorVol+'%';
  localStorage.setItem('cwmon_hz',cwMonitorHz);
  localStorage.setItem('cwmon_vol',cwMonitorVol);
  if(cwOsc)cwOsc.frequency.setTargetAtTime(cwMonitorHz,cwAudioCtx.currentTime,.005);
  if(!cwMonitorEnabled)cwMonitorStop();
}
function initCWAudio(){
  if(!cwAudioCtx){
    cwAudioCtx=new (window.AudioContext||window.webkitAudioContext)();
    cwOsc=cwAudioCtx.createOscillator();cwGain=cwAudioCtx.createGain();
    cwOsc.type='sine';cwOsc.frequency.value=cwMonitorHz;cwGain.gain.value=0;
    cwOsc.connect(cwGain);cwGain.connect(cwAudioCtx.destination);cwOsc.start();
  }
  if(cwAudioCtx.state==='suspended')cwAudioCtx.resume();
}
function cwTone(down){
  if(!cwAudioCtx||!cwGain)return;
  const t=cwAudioCtx.currentTime;
  cwGain.gain.cancelScheduledValues(t);
  cwGain.gain.setTargetAtTime(down&&cwMonitorEnabled?cwMonitorVol/100*0.20:0,t,.003);
}
function toggleCWMonitor(){
  cwMonitorEnabled=!cwMonitorEnabled;
  localStorage.setItem('cwmon_enabled',cwMonitorEnabled?'1':'0');
  updateCWMonitorUI();
  if(cwMonitorEnabled)initCWAudio();else cwMonitorStop();
}
function updateCWMonitorUI(){
  $('cwmonbtn').textContent=cwMonitorEnabled?'ON':'OFF';
  $('cwmonbtn').className=cwMonitorEnabled?'on':'';
}
updateCWMonitorUI();saveCWMonitor();
// Preglednici dopuštaju zvuk tek nakon korisničkog klika/tipa.
document.addEventListener('pointerdown',()=>{if(cwMonitorEnabled)initCWAudio()},{passive:true});
document.addEventListener('keydown',()=>{if(cwMonitorEnabled)initCWAudio()});

const CW_MORSE={A:'.-',B:'-...',C:'-.-.',D:'-..',E:'.',F:'..-.',G:'--.',H:'....',I:'..',J:'.---',K:'-.-',L:'.-..',M:'--',N:'-.',O:'---',P:'.--.',Q:'--.-',R:'.-.',S:'...',T:'-',U:'..-',V:'...-',W:'.--',X:'-..-',Y:'-.--',Z:'--..',
'0':'-----','1':'.----','2':'..---','3':'...--','4':'....-','5':'.....','6':'-....','7':'--...','8':'---..','9':'----.',
'/':'-..-.','?':'..--..','.':'.-.-.-',',':'--..--','=':'-...-','+':'.-.-.','-':'-....-','@':'.--.-.',':':'---...'};
// CW monitor: rasporedjuje samo kratki dio unaprijed; nova WPM vrijednost
// koristi se za svaki sljedeci element, bez rasporedjivanja cijelog makroa.
let cwMonitorEnd=0, cwMonitorTimer=null, cwMonitorEvents=[], cwMonitorIndex=0;
function cwMonitorStop(){
  if(cwMonitorTimer!==null){clearInterval(cwMonitorTimer);cwMonitorTimer=null;}
  cwMonitorEvents=[];cwMonitorIndex=0;
  if(!cwAudioCtx||!cwGain)return;
  const now=cwAudioCtx.currentTime;
  cwGain.gain.cancelScheduledValues(now);
  cwGain.gain.setTargetAtTime(0,now,.003);
  cwMonitorEnd=now;
}
function cwMonitorPlay(text,wpm){
  cwMonitorStop();
  if(!cwMonitorEnabled)return;
  initCWAudio();
  if(!cwAudioCtx||!cwGain)return;
  // Eventi su {on,units}; 1u = 1.2/WPM sekundi.
  let started=false,gap=false;
  for(const c of String(text).toUpperCase()){
    if(c===' '){gap=true;continue;}
    const code=CW_MORSE[c];if(!code)continue;
    if(started)cwMonitorEvents.push({on:false,units:gap?7:3});
    started=true;gap=false;
    for(let i=0;i<code.length;i++){
      if(i)cwMonitorEvents.push({on:false,units:1});
      cwMonitorEvents.push({on:true,units:code[i]==='.'?1:3});
    }
  }
  if(!cwMonitorEvents.length)return;
  cwMonitorIndex=0;
  cwMonitorEnd=cwAudioCtx.currentTime+.08;
  // Pocetni WPM je rezervna vrijednost dok ne stigne novo stanje radija.
  const fallbackWpm=+wpm||20;
  const tick=()=>{
    if(!cwAudioCtx||!cwGain)return;
    const ctx=cwAudioCtx,g=cwGain.gain;
    while(cwMonitorIndex<cwMonitorEvents.length && cwMonitorEnd<ctx.currentTime+.10){
      const ev=cwMonitorEvents[cwMonitorIndex++];
      const speed=Math.max(5,Math.min(60,Number(S.cwspd)||fallbackWpm));
      const duration=ev.units*1.2/speed;
      const t=Math.max(cwMonitorEnd,ctx.currentTime+.005);
      const level=cwMonitorVol/100*.20;
      if(ev.on){
        g.setValueAtTime(0,t);
        g.linearRampToValueAtTime(level,t+.003);
        g.setValueAtTime(level,Math.max(t+.003,t+duration-.003));
        g.linearRampToValueAtTime(0,t+duration);
      }else{
        g.setValueAtTime(0,t);
      }
      cwMonitorEnd=t+duration;
    }
    if(cwMonitorIndex>=cwMonitorEvents.length){
      clearInterval(cwMonitorTimer);cwMonitorTimer=null;
    }
  };
  tick();
  if(cwMonitorIndex<cwMonitorEvents.length)cwMonitorTimer=setInterval(tick,25);
}
function cwSub(t){return t.replace(/\(call\)/g,($('callsign').value||'').trim().toUpperCase())
  .replace(/\(rst\)/g,($('rst').value||'').trim().toUpperCase())}
function buildMacros(){const box=$('macros');box.innerHTML='';
  MACROS.forEach((t,i)=>{const e=document.createElement('button');e.textContent=MNAMES[i]+(t?' ·':'');
    e.title=MNAMES[i]+': '+(t||'(empty)')+'  (right click = rename)';
    e.onclick=()=>t&&tx('cw',cwSub(t));
    e.oncontextmenu=ev=>{ev.preventDefault();renameMacro(i)};box.appendChild(e)})}
function renameMacro(i){
  const n=(prompt('New macro name '+MNAMES[i]+' (max 8 char):',MNAMES[i])||'').trim().slice(0,8);
  if(!n)return;
  MNAMES[i]=n;saveMacros();
}
function toggleEdit(){const ed=$('medit');ed.style.display=ed.style.display=='none'?'block':'none';
  const box=$('minp');box.innerHTML='';
  MACROS.forEach((t,i)=>{const e=document.createElement('input');e.value=t;e.maxLength=1000;
    e.placeholder=MNAMES[i]+' (max 1000 characters)';
    e.style.cssText='padding:8px;border-radius:6px;border:0;background:#0b0f14;color:var(--fg);font-family:ui-monospace,monospace';
    e.oninput=()=>MACROS[i]=e.value;box.appendChild(e)})}
async function persistMacros(closeEditor=false){
  try{
    const payload={macros:MACROS,names:MNAMES,
      mycall:($('mycall').value||'').trim().toUpperCase(),
      gridsquare:($('grid').value||'').trim().toUpperCase()};
    const r=await fetch('/api/macros',{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify(payload)});
    const d=await r.json();
    if(!r.ok||!d.ok)throw Error(d.err||'Spremanje nije uspjelo');
    const check=await fetch('/api/macros',{cache:'no-store'});
    if(!check.ok)throw Error('Ne mogu potvrditi spremljene makroe');
    const saved=await check.json();
    if(JSON.stringify(saved.macros)!==JSON.stringify(MACROS)||
       JSON.stringify(saved.names)!==JSON.stringify(MNAMES)||
       saved.mycall!==payload.mycall||saved.gridsquare!==payload.gridsquare)
      throw Error('Podaci nakon spremanja nisu jednaki unesenima');
    if(closeEditor)$('medit').style.display='none';
    buildMacros();
  }catch(e){alert('CW makroi: '+e.message);}
}
function saveMy(){return persistMacros(false)}
function saveMacros(){return persistMacros(true)}
function sendCW(){const e=$('cwtxt');if(e.value.trim())tx('cw',cwSub(e.value));e.value='';e.focus()}
function saveQSO(){
  const call=($('callsign').value||'').trim().toUpperCase(),rst=($('rst').value||'').trim().toUpperCase()||'599',
        rstr=($('rstrcv').value||'').trim().toUpperCase()||'599',
        name=($('qsoname').value||'').trim(),qth=($('qth').value||'').trim();
  if(!call){const b=$('savebtn');b.textContent='UPISI CALL!';setTimeout(()=>b.textContent='SAVE',1500);return}
  fetch('/api/log',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({call,rst,rstr,name,qth})}).then(r=>r.json()).then(d=>{
      const b=$('savebtn');b.textContent=d.ok?('OK QSO '+d.count):'GRESKA';
      if(d.ok){ ['callsign','rst','rstrcv','qsoname','qth'].forEach(id=>$(id).value=''); $('callsign').focus(); dupePaint(); dupeAfterSave(); }
      setTimeout(()=>b.textContent='SAVE',1500)})}
// TAB navigacija isključivo kroz QSO unos i SAVE (Shift+Tab ide unatrag).
// CW/SSB DUPE: cijeli ADIF LOG, isti band + mode. Nikada ne blokira SAVE.
let dupeBand='',dupeMode='',dupeCalls=new Set(),dupeTimer=null,dupeSerial=0;
function dupeModeOf(mode){mode=String(mode||'').toUpperCase();return ['USB','LSB','SSB'].includes(mode)?'SSB':(['CW','CW-R'].includes(mode)?'CW':mode)}
function dupeBandOf(freq){const f=Number(freq)||0;const bands=[[1800000,'160M'],[3500000,'80M'],[5300000,'60M'],[7000000,'40M'],[10100000,'30M'],[14000000,'20M'],[18068000,'17M'],[21000000,'15M'],[24890000,'12M'],[28000000,'10M'],[50000000,'6M'],[70000000,'4M'],[144000000,'2M'],[430000000,'70CM']];for(let i=bands.length-1;i>=0;i--)if(f>=bands[i][0])return bands[i][1];return ''}
function dupePaint(){const el=$('callsign');if(!el)return;const call=el.value.trim().toUpperCase();const duplicate=!!call&&dupeCalls.has(call)&&!!dupeBand&&!!dupeMode;el.style.color=duplicate?'#ff4545':'#f5a623';el.title=duplicate?'DUPE: '+dupeBand+' '+dupeMode+' (veza je dopuštena)':''}
async function dupeRefresh(){const band=dupeBandOf(S.freq),mode=dupeModeOf(S.mode);if(band===dupeBand&&mode===dupeMode)return;dupeBand=band;dupeMode=mode;dupeCalls=new Set();dupePaint();const serial=++dupeSerial;if(!band||!mode)return;try{const r=await fetch('/api/log/worked?band='+encodeURIComponent(band)+'&mode='+encodeURIComponent(mode),{cache:'no-store'});const d=await r.json();if(!r.ok||!d.ok)throw Error(d.error||'LOG');if(serial!==dupeSerial)return;dupeCalls=new Set(d.calls||[]);dupePaint()}catch(e){if(serial===dupeSerial){dupeCalls=new Set();dupePaint();console.warn('DUPE provjera nije dostupna:',e)}}}
$('callsign').addEventListener('input',dupePaint);
function dupeAfterSave(){dupeBand='';dupeMode='';dupeRefresh()}
const QSO_TAB_IDS=['callsign','rst','rstrcv','qsoname','qth','savebtn'];
document.addEventListener('keydown', e=>{
  if(e.key!=='Tab'||e.altKey||e.ctrlKey||e.metaKey)return;
  // Ne presreći Tab dok je otvoren dijalog ili drugi prozor za uređivanje.
  const current=QSO_TAB_IDS.indexOf(document.activeElement.id);
  if(current<0 && document.activeElement!==document.body && document.activeElement!==document.documentElement)return;
  e.preventDefault();
  const next=current<0?0:(current+(e.shiftKey?-1:1)+QSO_TAB_IDS.length)%QSO_TAB_IDS.length;
  $(QSO_TAB_IDS[next]).focus();
});
$('cwtxt').onkeydown=e=>{if(e.key=='Enter')sendCW()};
fetch('/api/macros').then(r=>r.json()).then(d=>{
  MACROS=(d.macros||[]).concat(['','','','','','','','','','','','','','','']).slice(0,15);
  if(d.names)MNAMES=(d.names||[]).concat(['M1','M2','M3','M4','M5','M6','M7','M8','M9','M10','M11','M12','M13','M14','M15']).slice(0,15);
  if(d.mycall)$('mycall').value=d.mycall;
  if(d.gridsquare)$('grid').value=d.gridsquare;
  buildMacros()});

// PTT HOLD i PTT TOGGLE dijele isti mikrofon i istu TX vezu.
const ptt=$('ptt'), pttToggle=$('pttToggle');
let pttHeld=false, pttLatched=false;
function pttReady(){
  if(!micReady || !['USB','LSB'].includes(S.mode)){
    $('mic').textContent='SSB TX: uključi MIC i odaberi USB/LSB';return false;
  }
  return !!ws && ws.readyState===1;
}
function pttActive(){return pttHeld||pttLatched}
function releasePTT(){
  if(!pttHeld)return;
  pttHeld=false;
  if(!pttLatched)tx('ptt',0);
  render();
}
ptt.addEventListener('pointerdown',e=>{
  if(!pttReady() || pttLatched)return;
  pttHeld=true;ptt.setPointerCapture(e.pointerId);tx('ptt',1);render();
});
ptt.addEventListener('pointerup',releasePTT);
ptt.addEventListener('pointercancel',releasePTT);
pttToggle.addEventListener('click',()=>{
  if(pttLatched){
    pttLatched=false;
    if(!pttHeld)tx('ptt',0);
  }else{
    if(!pttReady() || pttHeld)return;
    pttLatched=true;tx('ptt',1);
  }
  render();
});
// HOLD se otpušta gubitkom fokusa, TOGGLE ostaje uključen.
addEventListener('blur',releasePTT);
// Zatvaranje stranice otpušta PTT (server dodatno otpušta pri prekidu WS veze).
addEventListener('pagehide',()=>{pttHeld=false;pttLatched=false;tx('ptt',0)});

$('txf').onclick=()=>tx('txfreq',1);
function fmtT(hz){return Math.floor(hz/1e6)+'.'+String(Math.floor(hz%1e6/1e3)).padStart(3,'0')+'.'+String(Math.floor(hz%1e3/10)).padStart(2,'0')}
function sTxt(v){if(v<=120)return'S'+Math.round(v/120*9);return'S9+'+Math.round((v-120)/121*60)+'dB'}
function render(){
  if(S.rot_connected===true && Number.isFinite(S.rot_az)){
    rotWheel.dataset.az=Math.round(S.rot_az)+'°';
    rotWheel.classList.remove('rotOffline');
    // RAW daje kontinuirani mehanicki kut kroz sjever (bez skoka strelice na 0).
    const needleDeg=Number.isFinite(S.rot_raw)?S.rot_raw:S.rot_az;
    $('rotNeedle').style.transform='rotate('+needleDeg+'deg)';
    $('rotSafety').textContent=(S.rot_fault?'SAFETY LOCK: '+S.rot_fault+' · '+(S.rot_stop_result||''):'MONITOR: ACTIVE');
    $('rotSafety').style.color=S.rot_fault?'#ff7474':'#e5b45a';
    $('rotGo').disabled=!!S.rot_fault;
  } else if(S.rot_connected===false){
    rotWheel.dataset.az='---°';
    rotWheel.classList.add('rotOffline');
    $('rotSafety').textContent=S.rot_fault?'SAFETY LOCK: '+S.rot_fault+' · '+(S.rot_stop_result||''):'MONITOR: NO conn.';
    $('rotGo').disabled=!!S.rot_fault;
  }
  if(S.freq!=null){const s=String(S.freq).padStart(9,'0');PL.forEach((p,i)=>$('d'+i).textContent=s[i]);$('d0').style.display=S.freq>=100000000?'':'none'}
  MODES.forEach(m=>$('mode_'+m).className=S.mode==m?'sel':'');
  [1,2,3].forEach(f=>$('filt_'+f).className=S.filt===f?'sel':'');
  const yaesu=S.model==='FT-991A';
  $('filts').style.display=yaesu?'none':'';
  $('widthPanel').hidden=!yaesu;
  $('filterTitle').textContent=yaesu?'WIDTH (Hz)':'Filter';
  $('vfoB').title=yaesu?'Select logical B':'';
  if(yaesu){$('vfoA').className=S.ui_vfo==='B'?'':'sel';$('vfoB').className=S.ui_vfo==='B'?'sel':'';}else{$('vfoA').className='';$('vfoB').className='';}
  $('vfoA').title=yaesu?'A is the active receive VFO':'';
  if(yaesu){
    const ssb=['USB','LSB'].includes(S.mode), cw=['CW','CW-R'].includes(S.mode), digital=['RTTY','RTTY-R'].includes(S.mode);
    const nar=!!S.narrow;
    const widths=ssb?(nar?[1500,200,400,600,850,1100,1350,1500,1650,1800]:[2400,0,0,0,0,0,0,0,0,1800,1950,2100,2200,2300,2400,2500,2600,2700,2800,2900,3000,3200]):(cw||digital)?(nar?[cw?500:300,50,100,150,200,250,300,350,400,450,500]:[cw?2400:500,0,0,0,0,0,0,0,0,0,cw?0:500,800,1200,1400,1700,2000,2400,3000]):[];
    const sel=$('widthSelect'), key=S.mode+':'+S.narrow;
    if(sel.dataset.key!==key){sel.dataset.key=key;sel.replaceChildren(new Option('—',''));widths.forEach((hz,i)=>{if(hz)sel.add(new Option(hz+' Hz'+(i===0?' (default)':''),i))});}
    sel.disabled=!widths.length||S.narrow==null||!S.radio_connected;
    if(document.activeElement!==sel)sel.value=S.width_code==null?'':String(S.width_code);
    $('narrowBtn').disabled=!widths.length||S.narrow==null||!S.radio_connected;
    $('narrowBtn').className=nar?'on':'';
    $('widthInfo').textContent=widths.length?(widths[S.width_code]&&S.width_code!=null?widths[S.width_code]+' Hz':'Waiting for WIDTH'):'WIDTH unavailable in this mode';
  }

  TOG.forEach(([k])=>{ $('tog_'+k).style.display=yaesu?'none':''; $('tog_'+k).className=S[k]?'on':''; });
  YTOG.forEach(([k])=>{const e=$('tog_'+k);e.style.display=yaesu?'':'none';e.className=S[k]?'on':'';e.disabled=!S.radio_connected||S[k]==null;});
  $('pre').style.display=yaesu?'none':'';
  PRE.forEach(([v])=>$('pre_'+v).className=S.preamp==v?'sel':'');
  $('s_cwspd').max=S.model==='FT-991A'?60:48;
  const powerSlider=$('s_power');
  powerSlider.min=yaesu?5:0;
  powerSlider.max=yaesu?(Number(S.freq)>=144000000?50:100):255;
  SL.forEach(([k])=>{if(S[k]!=null&&document.activeElement!==$('s_'+k)){const yw=yaesu&&k==='power';const e=$('s_'+k);e.value=yw?Math.max(5,Math.min(+e.max,Math.round(S[k]*100/255))):S[k];setFill(e);$('v_'+k).textContent=yw?e.value+' W':PCT.includes(k)?Math.round(S[k]/2.55):S[k]}});
  ptt.className=pttHeld?'on':'';
  pttToggle.className=pttLatched?'on':'';
  pttToggle.textContent=pttLatched?'PTT ON (click OFF)':'PTT (toggle)';
  if(S.split&&S.txfreq!=null){$('txf').style.display='block';$('txf').textContent='TX '+fmtT(S.txfreq)}
  else $('txf').style.display='none';
  $('splitb').style.display=S.split?'inline':'none';
  const ym=S.model==='FT-991A';
  $('y_alc_meter').style.display='';
  $('y_hi_swr').textContent=ym&&S.y_hi_swr===1?'HI SWR':'';
  if(ym){
    for(const [key,id,tx] of [['y_s','s',false],['y_po','p',true],['y_swr','w',true],['y_alc','a',true]]){
      const v=S.radio_connected && Boolean(S.ptt)===tx ? S[key]:null;
      const raw=v==null?0:Math.max(0,Math.min(255,Number(v)));
      const maxW=Number(S.freq)>=144000000?50:100;
      const ratio=1+raw/130;
      let pct=raw/255*100, label=String(raw);
      if(id==='p') label=Math.round(raw/255*maxW)+' W';
      if(id==='a'){const alc=Math.min(100,Math.round(raw/255*40)*3);label=String(alc);pct=alc;}
      if(id==='w'){label=ratio.toFixed(1)+':1';pct=(ratio-1)/2*100;}
      $('m_'+id).style.width=(v==null?0:Math.min(100,pct))+'%';
      $('t_'+id).textContent=v==null?'—':label;
      $('t_'+id).title='Yaesu CAT raw '+raw+'; '+(id==='w'?'estimated SWR (13 = 1.1:1)':id==='p'?'estimated power, linear scale '+maxW+' W':id==='a'?'ALC (beta19 value x3, capped at 100)':'raw S meter');
    }
  }else{
  const alc=Math.max(0,Math.min(100,Math.round(Number(S.alc_meter||0)*100/255)));
  $('m_a').style.width=alc+'%';$('t_a').textContent=String(alc);
  $('t_a').title='IC-7300 CI-V ALC (0-100%)';
  if(S.smeter!=null){$('m_s').style.width=S.smeter/241*100+'%';$('t_s').textContent=sTxt(S.smeter)}
  if(S.pwr_meter!=null){$('m_p').style.width=S.pwr_meter/255*100+'%';$('t_p').textContent=Math.round(S.pwr_meter/2.55)+'%'}
  if(S.swr!=null){$('m_w').style.width=S.swr/255*100+'%';$('t_w').textContent=(S.swr<=48?1+S.swr/96:1.5+(S.swr-48)/64).toFixed(2)}
  }
}
function conn(){
  ws=new WebSocket((location.protocol=='https:'?'wss':'ws')+'://'+location.host+'/ws');
  ws.onopen=()=>{ws.binaryType='arraybuffer';$('st').textContent='● connected';
    };
  ws.onclose=()=>{cwMonitorStop();pttHeld=false;pttLatched=false;render();$('st').textContent='○ disconnected';setTimeout(conn,1500)};
  ws.onmessage=e=>{if(typeof e.data!=='string')return onBin(e.data);const msg=JSON.parse(e.data);if(msg.cw_monitor){cwMonitorPlay(msg.cw_monitor.text,msg.cw_monitor.wpm);return;}if(msg.cw_monitor_stop){cwMonitorStop();return;}if(msg.swr_fault!=null)cwMonitorStop();if(msg.ptt!==undefined && Number(msg.ptt)!==Number(S.ptt))resetRxAudio();Object.assign(S,msg);if(msg.freq!==undefined||msg.mode!==undefined)dupeRefresh();if(msg.ptt===0 && pttLatched && !pttHeld){pttLatched=false;}render()};
}

// ---------- waterfall ----------
const cv=$('cv'),cx=cv.getContext('2d'),W=475,H=85,SH=35;let sc={lo:0,hi:0};
const STOPS=[[0,0,0],[0,0,140],[0,200,220],[255,230,0],[255,40,0]];
const LUT=Array.from({length:256},(_,i)=>{const x=i/255*4,j=Math.min(3,x|0),f=x-j;return STOPS[j].map((a,k)=>a+(STOPS[j+1][k]-a)*f)});
cx.fillStyle='#0b0f14';cx.fillRect(0,0,W,H);
function drawScope(d,audioScope=false){
  $('scopeLabel').textContent=audioScope?'AF waterfall (Hz): 0 · 1000 · 2000 · 3000 · 4000':'RF spectrum';
  $('spans').style.display=audioScope?'none':'';
  cv.style.cursor=audioScope?'default':'crosshair';
  const n=d.length,lo=+$('flo').value,hi=Math.max(lo+10,+$('fhi').value);
  cx.drawImage(cv,0,SH,W,H-SH-1,0,SH+1,W,H-SH-1);
  const img=cx.createImageData(W,1);
  for(let x=0;x<W;x++){const v=d[Math.min(n-1,x*n/W|0)],t=Math.max(0,Math.min(1,(v-lo)/(hi-lo))),c=LUT[t*255|0];img.data.set([c[0],c[1],c[2],255],x*4)}
  cx.putImageData(img,0,SH);
  cx.fillStyle='#0b0f14';cx.fillRect(0,0,W,SH);cx.strokeStyle='#f5a524';cx.beginPath();
  for(let x=0;x<W;x++){const y=SH-1-d[Math.min(n-1,x*n/W|0)]/160*(SH-2);x?cx.lineTo(x,y):cx.moveTo(x,y)}
  cx.stroke();
  if(!audioScope&&S.freq&&sc.hi>sc.lo){const x=(S.freq-sc.lo)/(sc.hi-sc.lo)*W;cx.fillStyle='#e5484d';cx.fillRect(x|0,0,1,H)}
}
cv.onclick=e=>{if(S.model==='FT-991A'||sc.hi<=sc.lo)return;const r=cv.getBoundingClientRect();
  tx('freq',Math.round((sc.lo+(e.clientX-r.left)/r.width*(sc.hi-sc.lo))/10)*10)};
[2500,5000,10000,25000,50000,100000,250000,500000].forEach(v=>{const b=document.createElement('button');
  b.textContent='±'+(v>=1000?v/1000+'k':v);b.onclick=()=>tx('span',v);$('spans').appendChild(b)});

// ---------- audio ----------
let ac,gain,nextT=0;
const rxSources=new Set();
function resetRxAudio(){
  for(const src of rxSources){try{src.stop();}catch(e){}}
  rxSources.clear();nextT=0;
}
function onBin(buf){const v=new DataView(buf),t=v.getUint8(0);
  if(t==1){sc.lo=v.getUint32(1);sc.hi=v.getUint32(5);drawScope(new Uint8Array(buf,9))}
  else if(t==4){sc.lo=sc.hi=0;drawScope(new Uint8Array(buf,1),true)}
  else if(t==2)playRx(new Uint8Array(buf,1))}
function playRx(d){
  if(!ac||pttActive())return; // RX audio ne čeka zakašnjelo CI-V PTT stanje
  const f=new Float32Array(d.length);
  for(let i=0;i<d.length;i++){const y=d[i]/255*2-1;f[i]=Math.sign(y)*(Math.pow(256,Math.abs(y))-1)/255}
  const b=ac.createBuffer(1,f.length,8000);b.copyToChannel(f,0);
  const s=ac.createBufferSource();s.buffer=b;s.connect(gain);
  const t=ac.currentTime;
  if(nextT>t+0.35)resetRxAudio(); // discard stale scheduled audio
  if(nextT<t+0.015)nextT=t+0.10;
  rxSources.add(s);s.onended=()=>rxSources.delete(s);
  s.start(nextT);nextT+=b.duration}
$('vol').oninput=()=>gain&&(gain.gain.value=$('vol').value/100);
let micReady=false,micStream=null,micProcessor=null;
async function startAudio(){
  if(ac)return;
  ac=new AudioContext();gain=ac.createGain();gain.gain.value=$('vol').value/100;
  gain.connect(ac.destination);
  $('aud').className='on';$('aud').textContent='🔊 Audio ON';
}
$('aud').onclick=()=>startAudio().catch(e=>$('mic').textContent='Audio: '+e.message);
$('micbtn').onclick=async()=>{
  if(micReady){
    releasePTT();if(pttLatched){pttLatched=false;tx('ptt',0);render()}micReady=false;
    if(micProcessor){micProcessor.disconnect();micProcessor.onaudioprocess=null;micProcessor=null}
    if(micStream){micStream.getTracks().forEach(t=>t.stop());micStream=null}
    $('micbtn').textContent='🎤 MIC OFF';$('micbtn').className='';
    $('mic').textContent='';return;
  }
  try{
    await startAudio();
    micStream=await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:false,noiseSuppression:false,autoGainControl:false}});
    const src=ac.createMediaStreamSource(micStream);
    micProcessor=ac.createScriptProcessor(2048,1,1);
    const silent=ac.createGain();silent.gain.value=0;
    micProcessor.connect(silent);silent.connect(ac.destination); // bez lokalnog mikrofonskog monitoringa
    micProcessor.onaudioprocess=e=>{
      if(!pttActive()||!['USB','LSB'].includes(S.mode)||!ws||ws.readyState!==1)return;
      const x=e.inputBuffer.getChannelData(0),r=ac.sampleRate/8000;
      const n=Math.floor(x.length/r),o=new Uint8Array(n+1);o[0]=3;
      for(let i=0;i<n;i++){
        const a=Math.floor(i*r),b=Math.min(x.length,Math.floor((i+1)*r));
        let v=0;for(let j=a;j<b;j++)v+=x[j];v/=Math.max(1,b-a);
        const m=Math.sign(v)*Math.log1p(255*Math.min(1,Math.abs(v)))/Math.log(256);
        o[i+1]=Math.round((m+1)/2*255);
      }
      if(ws.bufferedAmount<32000)ws.send(o);
    };
    src.connect(micProcessor);micReady=true;
    $('micbtn').textContent='🎤 MIC ON';$('micbtn').className='on';
    $('mic').textContent='mic ready';
  }catch(e){$('mic').textContent='Mikrofon: '+e.message+' (HTTPS ili localhost)'}
};
conn();

let swrSeen=0;
async function checkSWR(){
  try {
    const d=await (await fetch('/api/swr/status',{cache:'no-store'})).json();
    if(d.fault!=null && d.event_id!==swrSeen){
      swrSeen=d.event_id;
      // Jedna potvrda po alarmu, bez dva uzastopna popup prozora.
      alert('PREVISOK SWR: '+Number(d.fault).toFixed(2)+':1 (granica 1.40:1)!\nPredaja i CW makro su prekinuti.\nProvjeri antenu i prilagodbu.\nOK = potvrdi alarm i pokušaj otključati TX.');
      const reset=await fetch('/api/swr/reset',{method:'POST'});
      if(!reset.ok){const info=await reset.json();console.warn('SWR blokada ostaje aktivna:',info.error||reset.status);}
    }
  }catch(e){}
}
checkSWR();setInterval(checkSWR,750);
</script></body></html>
"""



class AlfaSpidReader:
    """Samo citanje polozaja RAK kontrolera; ne sadrzi naredbe za pokretanje."""
    QUERY = bytes.fromhex('57 00 00 00 00 00 00 00 00 00 00 1F 20')
    STOP = bytes.fromhex('57 00 00 00 00 00 00 00 00 00 00 0F 20')
    # Potvrdeno na stvarnom kontroleru: dva kraja na 180 stupnjeva
    # imaju razlicite RAW vrijednosti (-180 i +180).
    MIN_RAW, MAX_RAW = -180, 180

    def __init__(self, port='COM6', baud=1200):
        self.port, self.baud = port, baud
        self.ser = None
        self.last_error = ''

    def close(self):
        if self.ser is not None:
            try: self.ser.close()
            except Exception: pass
        self.ser = None

    def stop(self):
        if self.ser is None:
            raise RuntimeError('COM6 nije otvoren')
        self.ser.write(self.STOP)
        self.ser.flush()
        # STOP vraca 5 bajtova, ali ce ih sljedeci STATUS ocitati nakon resetiranja buffera.

    def go(self, az, current_raw):
        if type(az) is not int or not 0 <= az <= 359:
            raise ValueError('Neispravan azimut')
        if type(current_raw) is not int or not self.MIN_RAW <= current_raw <= self.MAX_RAW:
            raise ValueError('Stvarni polozaj nije potvrden unutar dozvoljenog raspona')
        raw = az if az <= 179 else az - 360
        if not self.MIN_RAW <= raw <= self.MAX_RAW:
            raise ValueError('Cilj izvan dozvoljenog raspona')
        if self.ser is None:
            raise RuntimeError('COM6 nije otvoren')
        h = f'{raw+360:03d}0'.encode('ascii')
        packet = b'\x57' + h + b'\x00'*6 + b'\x2f\x20'
        assert len(packet) == 13
        self.ser.write(packet)
        self.ser.flush()

    def read(self):
        try:
            if self.ser is None:
                dev = serial.Serial()
                dev.port, dev.baudrate = self.port, self.baud
                dev.bytesize, dev.parity, dev.stopbits = 8, 'N', 1
                dev.timeout, dev.write_timeout = 1.5, 1.5
                dev.rtscts, dev.dsrdtr = False, False
                dev.rts, dev.dtr = False, False
                dev.open()
                self.ser = dev
            self.ser.reset_input_buffer()
            self.ser.write(self.QUERY)
            self.ser.flush()
            response = self.ser.read(5)
            if len(response) != 5 or response[0] != 0x57 or response[4] != 0x20:
                raise ValueError('Neispravan odgovor: ' + response.hex(' '))
            raw = response[1] * 100 + response[2] * 10 + response[3] - 360
            if not -360 <= raw <= 720:
                raise ValueError('Azimut izvan raspona')
            self.last_error = ''
            return {'rot_connected': True, 'rot_az': raw % 360, 'rot_raw': raw, 'rot_wire': response.hex(' ').upper()}
        except Exception as exc:
            self.last_error = str(exc)
            self.close()
            return {'rot_connected': False, 'rot_az': None, 'rot_error': self.last_error[:140]}

def load_cty(path):
    prefixes, exact = {}, {}
    country = None
    try:
        for line in path.read_text(encoding='utf-8-sig', errors='replace').splitlines():
            if not line.strip():
                continue
            if not line[0].isspace():
                country = line.split(':', 1)[0].strip()
                continue
            if not country:
                continue
            for item in re.split(r'[,;]', line.strip()):
                item = re.split(r'[\(\[\{<~]', item.strip(), maxsplit=1)[0].upper()
                if item.startswith('='):
                    exact[item[1:]] = country
                elif item:
                    prefixes[item] = country
        print(f'CTY: {len(prefixes)} prefixes, {len(exact)} exact calls')
    except OSError as exc:
        print(f'CTY: {exc}; Country column disabled')
    return prefixes, exact


def cq_country(text, cty):
    parts = str(text or '').upper().strip().split()
    if not parts or parts[0] != 'CQ':
        return ''
    call = next((x.strip('<>') for x in parts[1:] if re.fullmatch(r'<?(?=[A-Z0-9/]*[A-Z])(?=[A-Z0-9/]*[0-9])[A-Z0-9/]{3,15}>?', x)), '')
    if not call:
        return ''
    prefixes, exact = cty
    if call in exact:
        return exact[call]
    if call.endswith(('/MM', '/AM')):
        return ''
    for suffix in ('/P', '/M', '/QRP', '/A'):
        if call.endswith(suffix):
            call = call[:-len(suffix)]
            break
    if call in exact:
        return exact[call]
    for n in range(len(call), 0, -1):
        if call[:n] in prefixes:
            return prefixes[call[:n]]
    return ''


def cty_messages(status, cty):
    return [dict(m, country=cq_country(m.get('text'), cty)) for m in status.get('messages', [])]


RADIO_SELECT_HTML = """<div style="padding:8px;background:#263849;color:white">RADIO: <select id="rigSelect"><option>IC-7300</option><option>FT-991A</option></select> <button id="rigApply">CONNECT</button> <span id="rigInfo"></span> <button id="audioSettings">AUDIO SETTINGS</button> <button id="portSettings">COM SETTINGS</button><div id="portPanel" hidden style="padding:8px">IC-7300 CAT <select id="icomCat"></select> &nbsp; FT-991A CAT <select id="yaesuCat"></select> &nbsp; PTT / CW <select id="yaesuKey"></select> <button id="portSave">SAVE</button> <span id="portInfo"></span></div><div id="audioPanel" hidden style="padding:8px"><select id="audioRig"><option>IC-7300</option><option>FT-991A</option></select> RX <select id="audioRx"></select> TX <select id="audioTx"></select> <button id="audioSave">SAVE / APPLY</button> <span id="audioInfo"></span><div style="margin-top:8px">RX AUDIO GAIN <input id="rxGain" type="range" min="0" max="100" value="100"> <span id="rxGainVal">100%</span> &nbsp; TX AUDIO GAIN <input id="txGain" type="range" min="0" max="100" value="100"> <span id="txGainVal">100%</span> <span id="gainInfo"></span></div></div></div><script>
(()=>{const el=id=>document.getElementById(id);const keys=['icomCat','yaesuCat','yaesuKey'];el('portSettings').onclick=async()=>{try{const r=await fetch('/api/com-settings');const d=await r.json();if(!r.ok)throw Error(d.error);for(const k of keys){const sel=el(k);sel.replaceChildren();for(const p of d.ports)sel.add(new Option(p.device+' | '+p.description,p.device));if(!d.ports.some(p=>p.device===d[k]))sel.add(new Option(d[k]+' (offline)',d[k]));sel.value=d[k];}el('portPanel').hidden=!el('portPanel').hidden;}catch(e){el('portInfo').textContent=e.message}};el('portSave').onclick=async()=>{try{const body=Object.fromEntries(keys.map(k=>[k,el(k).value]));const r=await fetch('/api/com-settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});const d=await r.json();if(!r.ok)throw Error(d.error);el('portInfo').textContent='Saved - select radio and press CONNECT';}catch(e){el('portInfo').textContent=e.message}}})();
(()=>{const el=id=>document.getElementById(id);let data;function fill(){for(const [id,key,i] of [['audioRx','rx',0],['audioTx','tx',1]]){const sel=el(id),spec=data.profiles[el('audioRig').value][i];sel.replaceChildren();sel.add(new Option('Select device',''));for(const d of data.devices.filter(d=>d[key])){const opt=new Option(d.name+' | '+d.host,d.index);sel.add(opt);if(typeof spec==='object'&&spec&&spec.name===d.name&&spec.host===d.host)sel.value=d.index;else if(typeof spec==='number'&&spec===d.index)sel.value=d.index;} }}el('audioSettings').onclick=async()=>{try{data=await (await fetch('/api/audio-settings')).json();if(data.error)throw Error(data.error);el('audioRig').value=data.model;fill();el('audioPanel').hidden=!el('audioPanel').hidden; if(!el('audioPanel').hidden)el('audioPanel').dispatchEvent(new Event('gainload'))}catch(e){el('rigInfo').textContent=e.message}};el('audioRig').onchange=fill;el('audioSave').onclick=async()=>{try{if(!el('audioRx').value||!el('audioTx').value)throw Error('Select RX and TX');const r=await fetch('/api/audio-settings',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({model:el('audioRig').value,rx:el('audioRx').value,tx:el('audioTx').value})});const d=await r.json();if(!r.ok)throw Error(d.error);el('audioInfo').textContent='Saved';data=await (await fetch('/api/audio-settings')).json();}catch(e){el('audioInfo').textContent=e.message}}})();

(()=>{const el=id=>document.getElementById(id);let profiles=null,seq=0,queue=Promise.resolve();
async function load(){const n=++seq;const d=await (await fetch('/api/audio-gain')).json();if(n!==seq||!d.gains)return;profiles=d.gains;const p=profiles[el('audioRig').value];if(!p)return;['rx','tx'].forEach((k,i)=>{el(k+'Gain').value=p[i];el(k+'GainVal').textContent=p[i]+'%';});}
function reload(){load().catch(e=>el('gainInfo').textContent=e.message)}
el('audioPanel').addEventListener('gainload',reload);
el('audioRig').addEventListener('change',reload);
for(const k of ['rx','tx']){const slider=el(k+'Gain');slider.oninput=()=>el(k+'GainVal').textContent=slider.value+'%';slider.onchange=()=>{const d={model:el('audioRig').value,rx:+el('rxGain').value,tx:+el('txGain').value};queue=queue.catch(()=>{}).then(async()=>{const r=await fetch('/api/audio-gain',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(d)});const j=await r.json();if(!r.ok)throw Error(j.error);el('gainInfo').textContent='Saved';}).catch(e=>el('gainInfo').textContent=e.message);};}
})();
(async()=>{const sel=document.getElementById('rigSelect'),info=document.getElementById('rigInfo');const d=await (await fetch('/api/radio')).json();sel.value=d.model;info.textContent=d.rx_only?'RX ONLY beta':d.model;document.getElementById('rigApply').onclick=async()=>{if(!confirm('STOP TX / AUTO SEQ before change radio. Proceed?'))return;try{const r=await fetch('/api/radio',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({model:sel.value})});const d=await r.json();if(!r.ok)throw Error(d.error);location.reload()}catch(e){info.textContent=e.message}}})();
</script>"""

def make_app(radio, password, audio=None):
    cty = load_cty(Path(__file__).resolve().with_name("cty.dat"))
    app = web.Application(client_max_size=1024 * 1024)
    app['shutdown_key'] = load_shutdown_key()
    app['swr_runtime'] = {'fault': None, 'event_id': 0}
    app['shutdown_attempts'] = {}
    app['clients'] = set()
    app['ft8_capture'] = FT8Capture(None) if audio and audio.dev_in is not None else None
    app['ft4_capture'] = FT4Capture(None) if audio and audio.dev_in is not None else None
    app['rotor'] = AlfaSpidReader()
    app['rot_state'] = {'rot_connected': False, 'rot_az': None}
    app['rot_lock'] = asyncio.Lock()
    # Vrijednosti koje se mijenjaju nakon pokretanja drzimo u obicnom dict-u.
    # aiohttp Application stanje ostaje nepromijenjeno nakon startup-a.
    app['rot_runtime'] = {
        'rot_last_read': 0.0, 'rot_target': None, 'rot_monitor_events': [],
        'rot_fault': None, 'rot_stop_result': '', 'rot_last_good': None,
        'rot_go_at': None,
    }
    app['ptt_runtime'] = {}
    app['ptt_runtime']['ft8_ptt_active'] = False
    app['ft8_tx'] = FT8ManualTX(radio, audio, app)
    app['ptt_runtime']['ft4_ptt_active'] = False
    app['ft4_tx'] = FT4ManualTX(radio, audio, app)
    app['ptt_runtime']['ptt_owner'] = None
    app['ptt_runtime']['ptt_since'] = 0.0
    app['ptt_runtime']['ptt_last_audio'] = 0.0
    app['macros'], app['macnames'], initial_mycall, initial_grid = load_macros()
    app['macro_identity'] = {'mycall': initial_mycall, 'grid': initial_grid}
    root = Path(__file__).parent

    @web.middleware
    async def auth(req, handler):
        if password:
            h = req.headers.get('Authorization', '')
            ok = False
            if h.startswith('Basic '):
                try:
                    ok = base64.b64decode(h[6:]).decode().split(':', 1)[1] == password
                except Exception:
                    pass
            if not ok:
                return web.Response(status=401, headers={'WWW-Authenticate': 'Basic realm="IC-7300"'})
        return await handler(req)
    app.middlewares.append(auth)

    gain_path = root / 'icweb_gain.json'
    gains = {'IC-7300': [100,100], 'FT-991A': [100,100]}
    try:
        saved_gains = json.loads(gain_path.read_text(encoding='utf-8'))
        for model in gains:
            pair = saved_gains.get(model)
            if isinstance(pair,list) and len(pair)==2:
                gains[model] = [max(0,min(100,int(v))) for v in pair]
    except (OSError,ValueError,TypeError,AttributeError): pass
    icom_base_gain = audio.gain if audio else 3.0
    def apply_gain():
        if audio:
            audio.gain = icom_base_gain if radio.model == 'IC-7300' else 1.0
            audio.rx_scale, audio.tx_scale = [v/100 for v in gains[radio.model]]
    apply_gain()

    async def audio_gain(req):
        if not audio: return web.json_response({'error':'Audio unavailable'},status=503)
        if req.method == 'GET': return web.json_response({'gains':gains,'model':radio.model})
        try:
            d=await req.json(); model=d['model']
            if model not in gains: raise ValueError('Invalid radio')
            pair=[int(d[k]) for k in ('rx','tx')]
            if any(v<0 or v>100 for v in pair): raise ValueError('Invalid gain')
            updated=dict(gains); updated[model]=pair
            tmp=gain_path.with_suffix('.tmp'); tmp.write_text(json.dumps(updated,indent=2),encoding='utf-8'); os.replace(tmp,gain_path)
            gains[model]=pair; apply_gain()
            return web.json_response({'ok':True})
        except Exception as exc: return web.json_response({'error':str(exc)},status=400)

    async def radio_select(req):
        if req.method == 'GET': return web.json_response({'model':radio.model,'connected':bool(radio.ser),'rx_only':False})
        model=(await req.json()).get('model')
        if model not in radio.profiles: return web.json_response({'error':'Nepoznat radio'},status=400)
        # CONNECT also reconnects the currently selected radio.
        if radio.state.get('ptt') or radio._cw_running or radio._key_down or app['ptt_runtime']['ptt_owner'] is not None or any(app['ft%d_tx'%n].status()['phase'] not in ('idle','stopped','done','error','completed') for n in (8,4)):
            return web.json_response({'error':'Prvo STOP TX / AUTO SEQ'},status=409)
        # Close all old browser sessions and stop audio before changing CAT.
        for client in list(app['clients']): await client.close()
        if audio:
            for name in ('inp','out'):
                stream=getattr(audio,name,None)
                if stream: stream.close(); setattr(audio,name,None)
            audio.ft8_stop(); audio.txbuf=np.zeros(0,np.float32)
        radio.switch(model)
        apply_gain()
        if audio:
            audio.dev_in, audio.dev_out = radio.audio_profiles[model]
            try: audio.start(audio.emit)
            except Exception as exc: print('Audio reconnect:',exc)
        for n in (8,4):
            cap=app['ft%d_capture'%n]
            if cap: cap.clear_band_history(None)
        return web.json_response({'ok':True})

    async def com_settings(req):
        ports = [dict(device=p.device, description=p.description) for p in list_ports.comports()]
        if req.method == 'GET':
            return web.json_response(dict(ports=ports, icomCat=radio.profiles['IC-7300'][0], yaesuCat=radio.profiles['FT-991A'][0], yaesuKey=radio.yaesu_key_port))
        if radio.state.get('ptt') or radio._cw_running or radio._key_down or app['ptt_runtime']['ptt_owner'] is not None or any(app['ft%d_tx'%n].status()['phase'] not in ('idle','stopped','done','error','completed') for n in (8,4)):
            return web.json_response({'error':'STOP TX / AUTO SEQ first'},status=409)
        try:
            d=await req.json()
            cfg={k:str(d[k]).strip().upper() for k in ('icomCat','yaesuCat','yaesuKey')}
            if any(not re.fullmatch(r'COM[1-9][0-9]*',v) for v in cfg.values()): raise ValueError('Invalid COM port')
            if cfg['yaesuCat']==cfg['yaesuKey']: raise ValueError('Yaesu CAT and PTT/CW must use different ports')
            path=Path(__file__).with_name('icweb_com.json')
            tmp=path.with_suffix('.tmp'); tmp.write_text(json.dumps(cfg,indent=2),encoding='utf-8'); os.replace(tmp,path)
            for model,k in (('IC-7300','icomCat'),('FT-991A','yaesuCat')):
                radio.profiles[model]=(cfg[k],*radio.profiles[model][1:])
            object.__setattr__(radio,'yaesu_key_port',cfg['yaesuKey'])
            return web.json_response({'ok':True})
        except Exception as exc: return web.json_response({'error':str(exc)},status=400)

    async def audio_settings(req):
        if not audio or sd is None:
            return web.json_response({'error':'Audio unavailable'},status=503)
        hosts=sd.query_hostapis()
        devices=[dict(index=i,name=d['name'],host=hosts[d['hostapi']]['name'],rx=bool(d['max_input_channels']),tx=bool(d['max_output_channels'])) for i,d in enumerate(sd.query_devices())]
        if req.method=='GET':
            return web.json_response(dict(devices=devices,profiles=radio.audio_profiles,model=radio.model))
        d=await req.json()
        model=d.get('model')
        if model not in radio.profiles: return web.json_response({'error':'Invalid radio'},status=400)
        if radio.state.get('ptt') or radio._cw_running or radio._key_down or app['ptt_runtime']['ptt_owner'] is not None or any(app['ft%d_tx'%n].status()['phase'] not in ('idle','stopped','done','error','completed') for n in (8,4)):
            return web.json_response({'error':'STOP TX / AUTO SEQ first'},status=409)
        try:
            pair=[]
            for key in ('rx','tx'):
                item=next(x for x in devices if x['index']==int(d[key]) and x[key])
                pair.append(dict(name=item['name'],host=item['host']))
            old=radio.audio_profiles[model]
            if model==radio.model:
                def close_audio():
                    for name in ('inp','out'):
                        stream=getattr(audio,name,None)
                        if stream is not None: stream.close(); setattr(audio,name,None)
                    audio.ft8_stop()
                    with audio.lock: audio.txbuf=np.zeros(0,np.float32)
                close_audio()
                audio.dev_in,audio.dev_out=pair
                audio.start(audio.emit)
                if audio.inp is None or audio.out is None:
                    close_audio(); audio.dev_in,audio.dev_out=old; audio.start(audio.emit)
                    raise ValueError('Audio open failed; previous profile restored')
            radio.audio_profiles[model]=pair
            path=Path(__file__).with_name('icweb_audio.json')
            tmp=path.with_suffix('.tmp'); tmp.write_text(json.dumps(radio.audio_profiles,indent=2),encoding='utf-8'); os.replace(tmp,path)
            return web.json_response({'ok':True})
        except Exception as exc:
            return web.json_response({'error':str(exc)},status=400)

    async def index(_):
        return web.Response(text=(INDEX_HTML.replace("['4',70100000]", "['2',144300000],['70cm',432200000]").replace("b+'m'","b==='70cm'?b:b+'m'") if radio.model=='FT-991A' else INDEX_HTML).replace('</header>', '</header>'+RADIO_SELECT_HTML,1), content_type='text/html', charset='utf-8')

    async def cw_page(_):
        return web.Response(text=CW_PAGE, content_type='text/html', charset='utf-8')

    async def api_pc_shutdown(req):
        # POST + zaseban tajni kljuc. Bez ispravnog kljuca nema gasenja.
        if os.name != 'nt':
            return web.json_response({'ok': False, 'err': 'Podrzan je samo Windows'}, status=400)
        # Browser mora dolaziti sa samog ICweb origin-a; blokira cross-site POST.
        origin = req.headers.get('Origin', '')
        expected = f'{req.scheme}://{req.host}'
        if not origin or origin != expected:
            return web.json_response({'ok': False, 'err': 'Neispravan Origin'}, status=403)
        client = req.remote or 'unknown'
        now = time.monotonic()
        attempts = app['shutdown_attempts']
        attempts[client] = [t for t in attempts.get(client, []) if now - t < 300]
        if len(attempts[client]) >= 5:
            return web.json_response({'ok': False, 'err': 'Previse pokusaja. Pricekaj 5 minuta.'}, status=429)
        try:
            payload = await req.json()
            key = payload.get('key', '')
        except Exception:
            key = ''
        if not isinstance(key, str) or not hmac.compare_digest(key, app['shutdown_key']):
            attempts[client].append(now)
            return web.json_response({'ok': False, 'err': 'Wrong key'}, status=403)
        # 15 s odgode da browser primi potvrdu, bez prisilnog zatvaranja aplikacija.
        try:
            subprocess.Popen(['shutdown.exe', '/s', '/t', '15'],
                             creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
        except Exception as exc:
            return web.json_response({'ok': False, 'err': 'Windows nije prihvatio gasenje: '+str(exc)[:120]}, status=500)
        print('[ICWEB] SHUTDOWN PC comfirmed; Windows will shutdown for 15 sec')
        return web.json_response({'ok': True})

    async def api_swr_status(_):
        return web.json_response({'fault': radio.swr_fault, 'event_id': app['swr_runtime']['event_id'], 'limit': SWR_LIMIT})

    async def api_swr_reset(_):
        if radio.model == 'FT-991A':
            radio.cw_stop()
            radio.cat('TX0')
            requested = time.monotonic()
            radio.cat('TX')
            await asyncio.sleep(0.35)
            if radio.tx_reply_at < requested or not radio.state.get('radio_connected') or time.monotonic()-radio.last_reply > 3 or radio.state.get('ptt') or radio._key_down or radio.ptt_ser or radio.cw_port:
                return web.json_response({'ok': False, 'error': 'RX nije potvrđen; TX ostaje blokiran'}, status=409)
            radio.swr_fault = None
            app['swr_runtime']['fault'] = None
            return web.json_response({'ok': True})
        # SWR TRIP vec salje PTT OFF, ali CI-V PTT stanje moze ostati zastarjelo.
        # Prije otkljucavanja ponovno posalji OFF i provjeri svjezu RF snagu.
        radio._cw_cancel = True
        radio.key(False)
        radio.send(b'\x17', b'\xFF')
        radio.send(b'\x1C\x00', b'\x00')
        radio.set('ptt', 0)
        now = time.monotonic()
        rf_recent = now - radio._last_pwr_at < 1.2 and radio._last_pwr_raw > 5
        if radio._key_down or rf_recent:
            return web.json_response({'ok': False, 'error': 'RF predaja je jos aktivna; TX ostaje blokiran'}, status=409)
        radio.swr_fault = None
        radio.swr_high_count = 0
        app['swr_runtime']['fault'] = None
        return web.json_response({'ok': True})

    async def api_ping(_):
        return web.json_response({'ok': True, 'radio_connected': bool(radio.ser)})

    async def api_macros_get(_):
        return web.json_response({'macros': app['macros'], 'names': app['macnames'],
                                  'mycall': app['macro_identity']['mycall'], 'gridsquare': app['macro_identity']['grid']})

    async def api_macros_post(req):
        try:
            d = await req.json()
            if not isinstance(d, dict):
                raise ValueError('Neispravan JSON zahtjev')
            # /cw ne salje mycall/gridsquare: sacuvaj postojece vrijednosti.
            macros = norm8(d.get('macros', app['macros']), count=15)
            names = norm_names(d.get('names', app['macnames']), count=15)
            mycall = str(d.get('mycall', app['macro_identity']['mycall']))[:12]
            grid = str(d.get('gridsquare', app['macro_identity']['grid']))[:8]
            saved = save_macros(macros, names, mycall, grid)
            # Stanje u memoriji mijenjamo tek nakon uspjesnog zapisa na disk.
            app['macros'][:] = saved['macros']
            app['macnames'][:] = saved['names']
            app['macro_identity']['mycall'] = saved['mycall']
            app['macro_identity']['grid'] = saved['gridsquare']
        except Exception as exc:
            print('!! CW makroi - greska spremanja:', repr(exc))
            return web.json_response({'ok': False, 'err': str(exc)}, status=400)
        return web.json_response({'ok': True, 'count': len(app['macros'])})

    async def ws_handler(req):
        ws = web.WebSocketResponse(heartbeat=10)
        await ws.prepare(req)
        app['clients'].add(ws)
        print('** WS klijent spojen:', req.remote)
        try:
            await ws.send_str(json.dumps(radio.state))
            await ws.send_str(json.dumps(app['rot_state']))
            async for m in ws:
                try:
                    if m.type == web.WSMsgType.TEXT:
                        d = json.loads(m.data)
                        k = d.get('k')
                        if k in ('rot_go', 'rot_stop', 'rot_reset'):
                            try:
                                async with app['rot_lock']:
                                    if k == 'rot_stop':
                                        await asyncio.to_thread(app['rotor'].stop)
                                        app['rot_runtime']['rot_target'] = None
                                        app['rot_runtime']['rot_go_at'] = None
                                    elif k == 'rot_reset':
                                        state = app['rot_state']
                                        if not state.get('rot_connected') or not isinstance(state.get('rot_raw'), int) or not -180 <= state['rot_raw'] <= 180:
                                            raise ValueError('RESET odbijen: nema valjanog RAW ocitanja')
                                        if time.monotonic() - app['rot_runtime']['rot_last_read'] > 3:
                                            raise ValueError('RESET odbijen: ocitanje zastarjelo')
                                        if app['rot_runtime']['rot_target'] is not None or state.get('rot_direction') not in ('---', None):
                                            raise ValueError('RESET odbijen: rotor nije potvrden kao miran')
                                        app['rot_runtime']['rot_fault'] = None
                                        app['rot_runtime']['rot_stop_result'] = ''
                                    else:
                                        if app['rot_runtime']['rot_fault']:
                                            raise ValueError('SAFETY LOCK: '+app['rot_runtime']['rot_fault']+'; prvo provjeri rotor pa RESET')
                                        state = app['rot_state']
                                        if not state.get('rot_connected') or state.get('rot_raw') is None:
                                            raise ValueError('Nema valjanog ocitanja rotora')
                                        # Ne dozvoli naredbu na temelju starog ocitanja.
                                        if time.monotonic() - app['rot_runtime']['rot_last_read'] > 3:
                                            raise ValueError('Ocitanje rotora je zastarjelo')
                                        await asyncio.to_thread(app['rotor'].go, d.get('v'), state['rot_raw'])
                                        app['rot_runtime']['rot_target'] = int(d['v'])
                                        app['rot_runtime']['rot_go_at'] = time.monotonic()
                                await ws.send_str(json.dumps({'rot_message': 'STOP poslan' if k=='rot_stop' else ('RESET prihvacen' if k=='rot_reset' else 'GO poslan')}))
                            except Exception as exc:
                                await ws.send_str(json.dumps({'rot_message': 'Greska: '+str(exc)}))
                        elif k == 'ptt':
                            want = bool(d.get('v'))
                            if want and radio.swr_fault is None and not app['ptt_runtime']['ft4_ptt_active'] and app['ft4_tx'].status()['phase'] not in FT4ManualTX.ACTIVE and not app['ptt_runtime']['ft8_ptt_active'] and app['ft8_tx'].status()['phase'] not in ('generating','waiting','ptt','transmitting') and app['ptt_runtime']['ptt_owner'] is None and radio.state.get('mode') in ('USB','LSB') and audio and audio.dev_out is not None and (radio.model == 'IC-7300' or getattr(audio, 'out', None) is not None):
                                app['ptt_runtime']['ptt_owner'] = ws
                                app['ptt_runtime']['ptt_since'] = time.monotonic()
                                app['ptt_runtime']['ptt_last_audio'] = time.monotonic()
                                try:
                                    radio.apply('ptt', 1)
                                except Exception as exc:
                                    app['ptt_runtime']['ptt_owner'] = None
                                    await ws.send_str(json.dumps({'swr_error':str(exc)}))
                            elif not want and app['ptt_runtime']['ptt_owner'] is ws:
                                app['ptt_runtime']['ptt_owner'] = None
                                radio.apply('ptt', 0)
                        elif k == 'powerbtn' and radio.model == 'FT-991A':
                            try:
                                if any(app['ptt_runtime'].get(key) for key in ('ptt_owner','ft8_ptt_active','ft4_ptt_active')) or app['ft8_tx'].status()['phase'] in ('generating','waiting','ptt','transmitting') or app['ft4_tx'].status()['phase'] in FT4ManualTX.ACTIVE:
                                    raise RuntimeError('POWER: prvo STOP TX / AUTO SEQ')
                                await asyncio.to_thread(radio.apply, k, d.get('v'))
                            except Exception as exc:
                                await ws.send_str(json.dumps({'swr_error':str(exc)}))
                        elif k == 'cw_stop':
                            app['ft8_tx'].stop() if app['ptt_runtime']['ft8_ptt_active'] else None
                            app['ptt_runtime']['ptt_owner'] = None
                            radio.apply(k, d.get('v'))
                            for client in list(app['clients']):
                                if not client.closed:
                                    await client.send_str(json.dumps({'cw_monitor_stop': True}))
                        elif k == 'cw':
                            if radio.swr_fault is not None:
                                await ws.send_str(json.dumps({'swr_error': 'SWR ZASTITA: potvrdi upozorenje'}))
                                continue
                            if app['ft8_tx'].status()['phase'] in ('generating','waiting','ptt','transmitting'):
                                await ws.send_str(json.dumps({'ft8_error':'FT8 TX aktivan; prvo STOP'}))
                                continue
                            cwtext = str(d.get('v') or '').replace('(call)', radio.callsign or '')
                            if radio.model == 'FT-991A':
                                try:
                                    radio.apply(k, d.get('v'))
                                    radio.cw_owner = ws
                                except Exception as exc:
                                    await ws.send_str(json.dumps({'swr_error':str(exc)})); continue
                            else: radio.apply(k, d.get('v'))
                            event = json.dumps({'cw_monitor': {'text': cwtext, 'wpm': radio.state.get('cwspd') or 20}})
                            for client in list(app['clients']):
                                if not client.closed:
                                    await client.send_str(event)
                        elif k and k not in ('ptt',):
                            radio.apply(k, d.get('v'))
                    elif m.type == web.WSMsgType.BINARY and audio and m.data[:1] == b'\x03' \
                            and app['ptt_runtime']['ptt_owner'] is ws and radio.state.get('ptt') \
                            and radio.state.get('mode') in ('USB','LSB'):
                        app['ptt_runtime']['ptt_last_audio'] = time.monotonic()
                        audio.play(m.data[1:])
                except Exception as e:
                    print('cmd err', repr(e))
        except Exception:
            import traceback
            print('!! WS PUKAO - razlog:')
            traceback.print_exc()
        finally:
            if radio.model == 'FT-991A' and radio.cw_owner is ws: radio.cw_stop()
            app['clients'].discard(ws)
            print('** WS klijent odspojen')
            if app['ptt_runtime']['ptt_owner'] is ws:
                app['ptt_runtime']['ptt_owner'] = None
                radio.apply('ptt', 0)
        return ws

    async def ft4_page(req):
        return web.Response(text=(FT4_RX_PAGE.replace("['6m',50318000]", "['6m',50318000],['2m',144170000],['70cm',432170000]") if radio.model=='FT-991A' else FT4_RX_PAGE), content_type='text/html')

    async def ft4_state(req):
        capture = app['ft4_capture']
        if capture:
            capture.clear_band_history(adif_band(int(radio.state.get('freq') or 0)))
        return web.json_response(dict(capture.status, messages=cty_messages(capture.status, cty), mycall=app['macro_identity']['mycall'], grid=app['macro_identity']['grid'], band=adif_band(int(radio.state.get('freq') or 0)), radio_freq=int(radio.state.get('freq') or 0)) if capture else {'enabled': False, 'messages': [], 'error': 'Pokreni ICweb s --audio-in'})

    async def ft4_tx_start(req):
        if radio.model == 'FT-991A' and not radio.digital_usb_ready:
            return web.json_response({'ok':False,'error':'Odaberi FT8/FT4 band za USB prije TX'},status=409)
        try:
            if radio.swr_fault is not None:
                raise ValueError('SWR ZASTITA: potvrdi upozorenje prije nove predaje')
            d = await req.json()
            app['ft4_tx'].start(str(d.get('message', '')).strip().upper(),
                                int(d.get('hz', 1500)), str(d.get('parity', 'even')),
                                bool(d.get('repeat', False)), str(d.get('dx_call', '')),
                                str(d.get('my_call', '')), int(d.get('max_attempts', 5)),
                                bool(d.get('auto_seq', False)), str(d.get('sent_report', '-10')),
                                bool(d.get('cq_mode', False)), bool(d.get('unlimited_cq', False)))
            return web.json_response({'ok': True, **app['ft4_tx'].status()})
        except (ValueError, TypeError) as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=400)

    async def ft4_tx_stop(req):
        app['ft4_tx'].stop()
        return web.json_response({'ok': True, **app['ft4_tx'].status()})

    async def ft4_tx_state(req):
        return web.json_response(app['ft4_tx'].status())

    async def ft8_page(req):
        return web.Response(text=(FT8_PAGE.replace("['6m',50313000]", "['6m',50313000],['2m',144174000],['70cm',432174000]") if radio.model=='FT-991A' else FT8_PAGE), content_type='text/html')

    async def ft8_state(req):
        capture = app['ft8_capture']
        if capture:
            capture.clear_band_history(adif_band(int(radio.state.get('freq') or 0)))
        return web.json_response(dict(capture.status, messages=cty_messages(capture.status, cty), mycall=app['macro_identity']['mycall'], grid=app['macro_identity']['grid'], band=adif_band(int(radio.state.get('freq') or 0)), radio_freq=int(radio.state.get('freq') or 0)) if capture else {'enabled': False, 'decoder': 'nije instaliran', 'last_file': '', 'period_utc': '', 'samples': 0, 'level': 0, 'dropped': 0, 'messages': [], 'decode_count': 0, 'decode_ms': 0, 'total_decoded': 0, 'decoding': False, 'error': 'Pokreni ICweb s --audio-in'})

    async def ft4_worked(req):
        # Za starije QSO zapise s pogrešno upisanim BAND poljem koristi FREQ,
        # ako postoji. Tako 7.0475 MHz ostaje 40M čak i ako je stari log upisao 60M.
        def logged_band(rec):
            freq_text = adif_field(rec, 'FREQ').strip()
            if freq_text:
                try:
                    freq_hz = round(float(freq_text) * 1_000_000)
                    if freq_hz > 0:
                        return adif_band(freq_hz)
                except (ValueError, OverflowError):
                    pass
            return adif_field(rec, 'BAND').strip().upper()

        try:
            with ADIF_LOCK:
                _, records = adif_load()
            current_band = adif_band(int(radio.state.get('freq') or 0))
            calls = sorted({adif_field(rec, 'CALL').strip().upper() for rec in records
                            if current_band and adif_field(rec, 'CALL').strip()
                            and logged_band(rec) == current_band
                            and adif_field(rec, 'MODE').strip().upper() == 'FT4'})
            return web.json_response({'ok': True, 'band': current_band, 'calls': calls})
        except Exception as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=500)

    async def ft4_qso_save(req):
        try:
            d = await req.json()
            call = str(d.get('call', '')).strip().upper()
            grid = str(d.get('grid', '')).strip().upper()
            rst = str(d.get('rst', '')).strip()
            rstr = str(d.get('rstr', '')).strip()
            if not re.fullmatch(r'[A-Z0-9/]{3,15}', call) or len(call)>10:
                raise ValueError('Pozivni znak mora imati 3-10 znakova')
            if grid and not re.fullmatch(r'[A-R]{2}[0-9]{2}(?:[A-X]{2})?', grid):
                raise ValueError('Neispravan DX lokator')
            if not re.fullmatch(r'[+-]?[0-9]{1,2}', rst) or not re.fullmatch(r'[+-]?[0-9]{1,2}', rstr):
                raise ValueError('FT4 raport mora biti broj, npr. -10 ili +03')
            freq = int(radio.state.get('freq') or 0)
            if freq <= 0:
                raise ValueError('Frekvencija radija nije dostupna')
            count = adif_append(call, rst, rstr, freq, 'FT4',
                                app['macro_identity']['mycall'], app['macro_identity']['grid'],
                                dxgrid=grid)
            return web.json_response({'ok': True, 'count': count})
        except (ValueError, TypeError) as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=500)

    async def ft4_set_band(req):
        # Brzi odabir standardnih FT4 dial frekvencija; nikad ne mijenjaj band za vrijeme TX-a.
        allowed = {1840000, 3575000, 5357000, 7047500, 10140000,
                   14080000, 18104000, 21140000, 24919000, 28180000, 50318000}
        if radio.model == "FT-991A": allowed.update({144170000,432170000})
        try:
            d = await req.json()
            hz = int(d.get('hz', 0))
            if hz not in allowed:
                raise ValueError('Nepodrzana FT4 frekvencija')
            phase = app['ft4_tx'].status().get('phase')
            if phase in ('generating', 'waiting', 'ptt', 'transmitting') or app['ft8_tx'].status()['phase'] in ('generating','waiting','ptt','transmitting','repeat_wait') or app['ptt_runtime'].get('ft4_ptt_active') or app['ptt_runtime'].get('ft8_ptt_active') or app['ptt_runtime'].get('ptt_owner') is not None or radio.state.get('ptt'):
                return web.json_response({'ok': False, 'error': 'Predaja ili FT4 AUTO SEQ je aktivan; prvo STOP i pricekaj RX.'}, status=409)
            if not radio.ser or not radio.ser.is_open:
                return web.json_response({'ok': False, 'error': 'CI-V nije spojen'}, status=503)
            radio.apply('freq', hz)
            if radio.model == 'FT-991A':
                radio.digital_usb_ready = False
                radio.cat('MD02'); radio.cat('MD0')
            else:
                radio.apply('mode', 'USB')
            if app['ft4_capture']:
                app['ft4_capture'].clear_band_history(adif_band(hz))
            return web.json_response({'ok': True, 'freq': hz, 'mode': 'USB'})
        except (ValueError, TypeError) as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=500)

    async def ft8_worked(req):
        try:
            with ADIF_LOCK:
                _, records = adif_load()
            current_band = adif_band(int(radio.state.get('freq') or 0))
            calls = sorted({adif_field(rec, 'CALL').strip().upper() for rec in records
                            if current_band and adif_field(rec, 'CALL').strip()
                            and adif_field(rec, 'BAND').strip().upper() == current_band
                            and adif_field(rec, 'MODE').strip().upper() == 'FT8'})
            return web.json_response({'ok': True, 'band': current_band, 'calls': calls})
        except Exception as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=500)

    async def ft8_qso_save(req):
        try:
            d = await req.json()
            call = str(d.get('call', '')).strip().upper()
            grid = str(d.get('grid', '')).strip().upper()
            rst = str(d.get('rst', '')).strip()
            rstr = str(d.get('rstr', '')).strip()
            if not re.fullmatch(r'[A-Z0-9/]{3,15}', call) or len(call)>10:
                raise ValueError('Pozivni znak mora imati 3-10 znakova')
            if grid and not re.fullmatch(r'[A-R]{2}[0-9]{2}(?:[A-X]{2})?', grid):
                raise ValueError('Neispravan DX lokator')
            if not re.fullmatch(r'[+-]?[0-9]{1,2}', rst) or not re.fullmatch(r'[+-]?[0-9]{1,2}', rstr):
                raise ValueError('FT8 raport mora biti broj, npr. -10 ili +03')
            freq = int(radio.state.get('freq') or 0)
            if freq <= 0:
                raise ValueError('Frekvencija radija nije dostupna')
            count = adif_append(call, rst, rstr, freq, 'FT8',
                                app['macro_identity']['mycall'], app['macro_identity']['grid'],
                                dxgrid=grid)
            return web.json_response({'ok': True, 'count': count})
        except (ValueError, TypeError) as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=500)

    async def ft8_set_band(req):
        # Brzi odabir standardnih FT8 dial frekvencija; nikad ne mijenjaj band za vrijeme TX-a.
        allowed = {1840000, 3573000, 5357000, 7074000, 10136000,
                   14074000, 18100000, 21074000, 24915000, 28074000, 50313000}
        if radio.model == "FT-991A": allowed.update({144174000,432174000})
        try:
            d = await req.json()
            hz = int(d.get('hz', 0))
            if hz not in allowed:
                raise ValueError('Nepodrzana FT8 frekvencija')
            phase = app['ft8_tx'].status().get('phase')
            if phase in ('generating', 'waiting', 'ptt', 'transmitting') or app['ft4_tx'].status()['phase'] in FT4ManualTX.ACTIVE or app['ptt_runtime'].get('ft4_ptt_active') or app['ptt_runtime'].get('ft8_ptt_active') or app['ptt_runtime'].get('ptt_owner') is not None or radio.state.get('ptt'):
                return web.json_response({'ok': False, 'error': 'Predaja ili FT8 AUTO SEQ je aktivan; prvo STOP i pricekaj RX.'}, status=409)
            if not radio.ser or not radio.ser.is_open:
                return web.json_response({'ok': False, 'error': 'CI-V nije spojen'}, status=503)
            radio.apply('freq', hz)
            if radio.model == 'FT-991A':
                radio.digital_usb_ready = False
                radio.cat('MD02'); radio.cat('MD0')
            else:
                radio.apply('mode', 'USB')
            if app['ft8_capture']:
                app['ft8_capture'].clear_band_history(adif_band(hz))
            return web.json_response({'ok': True, 'freq': hz, 'mode': 'USB'})
        except (ValueError, TypeError) as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=400)
        except Exception as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=500)

    async def ft8_tx_start(req):
        if radio.model == 'FT-991A' and not radio.digital_usb_ready:
            return web.json_response({'ok':False,'error':'Odaberi FT8/FT4 band za USB prije TX'},status=409)
        try:
            if radio.swr_fault is not None:
                raise ValueError('SWR ZASTITA: potvrdi upozorenje prije nove predaje')
            d = await req.json()
            app['ft8_tx'].start(str(d.get('message', '')).strip().upper(),
                                int(d.get('hz', 1500)), str(d.get('parity', 'even')),
                                bool(d.get('repeat', False)), str(d.get('dx_call', '')),
                                str(d.get('my_call', '')), int(d.get('max_attempts', 5)),
                                bool(d.get('auto_seq', False)), str(d.get('sent_report', '-10')),
                                bool(d.get('cq_mode', False)), bool(d.get('unlimited_cq', False)))
            return web.json_response({'ok': True, **app['ft8_tx'].status()})
        except (ValueError, TypeError) as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=400)

    async def ft8_tx_stop(req):
        if app['ft4_tx'].status()['phase'] in FT4ManualTX.ACTIVE or app['ptt_runtime'].get('ft4_ptt_active'):
            return web.json_response({'ok': False, 'error': 'FT4 TX aktivan'}, status=409)
        app['ft8_tx'].stop()
        return web.json_response({'ok': True, **app['ft8_tx'].status()})

    async def ft8_tx_state(req):
        return web.json_response(app['ft8_tx'].status())

    async def on_start(app):
        loop = asyncio.get_running_loop()
        previous_handler = loop.get_exception_handler()

        def connection_exception_handler(loop, context):
            exc = context.get('exception')
            handle = context.get('handle')
            callback = getattr(handle, '_callback', None)
            if (isinstance(exc, ConnectionResetError)
                    and getattr(exc, 'winerror', None) == 10054
                    and getattr(callback, '__qualname__', '') ==
                        '_ProactorBasePipeTransport._call_connection_lost'):
                print('[WS/TCP] Klijent prekinuo vezu (WinError 10054).')
                return
            if previous_handler is not None:
                previous_handler(loop, context)
            else:
                loop.default_exception_handler(context)

        loop.set_exception_handler(connection_exception_handler)
        loop = asyncio.get_running_loop()
        async def tx_watchdog():
            while True:
                await asyncio.sleep(0.25)
                owner = app['ptt_runtime']['ptt_owner']
                if radio.model == 'FT-991A' and (app['ptt_runtime'].get('ft8_ptt_active') or app['ptt_runtime'].get('ft4_ptt_active')) and (not radio.ser or not radio.state.get('radio_connected') or not radio.digital_usb_ready or time.monotonic()-radio.last_reply>3):
                    app['ft8_tx'].stop(); app['ft4_tx'].stop()
                    radio.ssb_ptt(False)
                if owner is not None and (time.monotonic()-app['ptt_runtime']['ptt_since']>(30 if radio.model=='FT-991A' else 180) or
                                         time.monotonic()-app['ptt_runtime']['ptt_last_audio']>3 or
                                         radio.state.get('mode') not in ('USB','LSB') or
                                         owner.closed):
                    app['ptt_runtime']['ptt_owner'] = None
                    radio.apply('ptt', 0)
        app['tx_watchdog_task'] = asyncio.create_task(tx_watchdog())

        async def rotor_poll():
            # Aktivna aplikacijska zastita; ne zamjenjuje hardverske granicnike.
            # RAW -180..180 ima dva razlicita mehanicka kraja.
            previous_raw = None
            previous_time = None
            stable_count = 0
            jump_count = 0
            last_event = None
            while True:
                async with app['rot_lock']:
                    state = await asyncio.to_thread(app['rotor'].read)
                    now = time.monotonic()
                    state['rot_target'] = app['rot_runtime']['rot_target']
                    warnings = []
                    if state['rot_connected']:
                        raw = state['rot_raw']
                        az = state['rot_az']
                        if not -180 <= raw <= 180:
                            warnings.append('RAW IZVAN GRANICA')
                        if previous_raw is None or previous_time is None or now - previous_time > 5:
                            state['rot_direction'] = 'NEPOZNAT'
                            state['rot_motion'] = 'POCETNO OCITANJE'
                            stable_count = 0
                        else:
                            delta = raw - previous_raw
                            dt = max(0.001, now - previous_time)
                            # Ne pretpostavljamo brzinu motora: veliki skok samo biljezimo.
                            if abs(delta) > 45:
                                # AlfaSpid poslije GO moze kratko vratiti zadani kut
                                # umjesto stvarnog. Jedno takvo ocitanje nije dokaz
                                # fizickog pomaka; trazimo 3 uzastopna odstupanja.
                                jump_count += 1
                                if jump_count >= 3:
                                    warnings.append('TRAJAN SKOK RAW >45° (3 OCITANJA)')
                                else:
                                    warnings.append('PRIJELAZNO RAW OCITANJE (%d/3) - PROVJERA' % jump_count)
                            else:
                                jump_count = 0
                            if abs(delta) < 0.5:
                                stable_count += 1
                                state['rot_direction'] = '---'
                                state['rot_motion'] = 'MIRUJE / NEMA PROMJENE'
                            else:
                                stable_count = 0
                                state['rot_direction'] = 'RASTE' if delta > 0 else 'PADA'
                                state['rot_motion'] = 'KRECE SE (PROCJENA)'
                        # Ne koristimo nevaljana ocitanja za sljedecu usporedbu.
                        if -180 <= raw <= 180 and (previous_raw is None or abs(raw - previous_raw) <= 45):
                            previous_raw, previous_time = raw, now
                            app['rot_runtime']['rot_last_good'] = now
                        elif not -180 <= raw <= 180:
                            previous_raw = previous_time = None
                        # Kod skoka zadrzi posljednji vjerodostojan RAW za usporedbu.
                        app['rot_runtime']['rot_last_read'] = now
                        if app['rot_runtime']['rot_target'] is not None:
                            target = app['rot_runtime']['rot_target']
                            # Razlika cilja i prikazanog azimuta, uz kruznu normalizaciju.
                            error = abs((az - target + 180) % 360 - 180)
                            if error <= 1 and stable_count >= 2 and jump_count == 0:
                                state['rot_motion'] = 'TARGET REACHED'
                                app['rot_runtime']['rot_target'] = None
                                state['rot_target'] = None
                    else:
                        if app['rot_runtime']['rot_target'] is not None:
                            warnings.append('GUBITAK COM6 VEZE TIJEKOM GO')
                        previous_raw = previous_time = None
                        jump_count = 0
                        stable_count = 0
                        state['rot_direction'] = '---'
                        state['rot_motion'] = 'NEMA VEZE'
                    # STOP se salje samo za anomaliju dok je GO aktivan.
                    # Gubitak veze moze onemoguciti STOP: to nije potvrda zaustavljanja.
                    critical = [w for w in warnings if not w.startswith('PRIJELAZNO RAW OCITANJE')]
                    if critical and app['rot_runtime']['rot_target'] is not None and not app['rot_runtime']['rot_fault']:
                        app['rot_runtime']['rot_fault'] = ' / '.join(critical)
                        app['rot_runtime']['rot_target'] = None
                        app['rot_runtime']['rot_go_at'] = None
                        state['rot_target'] = None
                        try:
                            await asyncio.to_thread(app['rotor'].stop)
                            app['rot_runtime']['rot_stop_result'] = 'STOP POSLAN (nije potvrdeno mirovanje)'
                        except Exception as exc:
                            app['rot_runtime']['rot_stop_result'] = 'STOP NIJE POTVRDEN: '+str(exc)[:90]
                        print('[ROTOR SAFETY]', app['rot_runtime']['rot_fault'], '|', app['rot_runtime']['rot_stop_result'])
                    state['rot_warning'] = ' / '.join(warnings)
                    state['rot_fault'] = app['rot_runtime']['rot_fault']
                    state['rot_stop_result'] = app['rot_runtime']['rot_stop_result']
                    state['rot_monitor_mode'] = 'SAFETY LOCK' if app['rot_runtime']['rot_fault'] else 'ACTIVE MONITOR'
                    if warnings:
                        event = (tuple(warnings), state.get('rot_raw'))
                        if event != last_event:
                            line = datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S') + ' | ' + state['rot_warning'] + ' | RAW=' + str(state.get('rot_raw'))
                            app['rot_runtime']['rot_monitor_events'].append(line)
                            app['rot_runtime']['rot_monitor_events'] = app['rot_runtime']['rot_monitor_events'][-50:]
                            print('[ROTOR MONITOR]', line)
                        last_event = event
                    else:
                        last_event = None
                    app['rot_state'].clear()
                    app['rot_state'].update(state)
                for client in list(app['clients']):
                    if not client.closed:
                        try: await client.send_str(json.dumps(state))
                        except Exception: pass
                await asyncio.sleep(1.0 if state['rot_connected'] else 3.0)
        app['rotor_task'] = asyncio.create_task(rotor_poll())

        async def bcast(d):
            for c in list(app['clients']):
                try:
                    await c.send_str(json.dumps(d))
                except Exception:
                    pass
        async def swr_trip(ratio):
            app['swr_runtime']['fault'] = ratio
            await bcast({'cw_monitor_stop': True})
            app['swr_runtime']['event_id'] += 1
            # Zaustavi sve aktivne generatore i audio, sprijeci AUTO SEQ restart.
            app['ft4_tx'].stop()
            app['ft8_tx'].stop()
            if audio:
                audio.ft8_stop()
                with audio.lock:
                    audio.txbuf = np.zeros(0, np.float32)
            app['ptt_runtime']['ptt_owner'] = None
            radio._cw_cancel = True
            radio._cw_generation += 1
            await bcast({'cw_monitor_stop': True})
            try:
                radio.key(False)
                radio.send(b'\x17', b'\xFF')
            except Exception as exc:
                print('[SWR SAFETY] CW stop:', exc)
            radio.apply('ptt', 0)
            await bcast({'swr_fault': ratio, 'swr_event_id': app['swr_runtime']['event_id']})

        radio.on_swr_trip = lambda ratio: loop.call_soon_threadsafe(asyncio.create_task, swr_trip(ratio))
        radio.on_change = lambda d: loop.call_soon_threadsafe(asyncio.ensure_future, bcast(d))
        radio.on_cw_key = lambda down: loop.call_soon_threadsafe(asyncio.ensure_future, bcast({'cw_key': int(down)}))

        async def bcast_bin(b):
            for c in list(app['clients']):
                try:
                    await c.send_bytes(b)
                except Exception:
                    pass
        post = lambda b: app['clients'] and loop.call_soon_threadsafe(asyncio.ensure_future, bcast_bin(b))
        radio.on_scope = post
        if audio:
            if app['ft8_capture']:
                audio.ft8_sink = lambda samples: (app['ft8_capture'].feed(samples), app['ft4_capture'].feed(samples) if app['ft4_capture'] else None)
            audio.audio_scope_enabled = lambda: radio.model == "FT-991A" and bool(app["clients"])
            audio.start(post)
        radio.launch()

    app.on_startup.append(on_start)
    async def on_cleanup(app):
        app['ft4_tx'].stop()
        app['ft8_tx'].stop()
        if app['ft4_capture']:
            app['ft4_capture'].running = False
            app['ft4_capture'].decoder_pool.shutdown(wait=False, cancel_futures=True)
        if app['ft8_capture']:
            app['ft8_capture'].running = False
            app['ft8_capture'].decoder_pool.shutdown(wait=False, cancel_futures=True)
        rot_task = app.get('rotor_task')
        if rot_task:
            rot_task.cancel()
            try: await rot_task
            except asyncio.CancelledError: pass
        app['rotor'].close()
        task = app.get('tx_watchdog_task')
        if task:
            task.cancel()
            try: await task
            except asyncio.CancelledError: pass
        if app['ptt_runtime']['ptt_owner'] is not None:
            app['ptt_runtime']['ptt_owner'] = None
            radio.apply('ptt', 0)
        if radio.model == 'FT-991A': radio.cw_stop()
    app.on_cleanup.append(on_cleanup)
    app.router.add_get('/api/audio-gain', audio_gain)
    app.router.add_post('/api/audio-gain', audio_gain)
    app.router.add_get('/api/com-settings', com_settings)
    app.router.add_post('/api/com-settings', com_settings)
    app.router.add_get('/api/audio-settings', audio_settings)
    app.router.add_post('/api/audio-settings', audio_settings)
    app.router.add_get('/api/radio', radio_select)
    app.router.add_post('/api/radio', radio_select)
    app.router.add_get('/', index)
    app.router.add_get('/cw', cw_page)
    app.router.add_get('/ft4', ft4_page)
    app.router.add_get('/api/ft4/state', ft4_state)
    app.router.add_get('/api/ft4/worked', ft4_worked)
    app.router.add_post('/api/ft4/qso/save', ft4_qso_save)
    app.router.add_post('/api/ft4/band', ft4_set_band)
    app.router.add_get('/api/ft4/tx/state', ft4_tx_state)
    app.router.add_post('/api/ft4/tx/start', ft4_tx_start)
    app.router.add_post('/api/ft4/tx/stop', ft4_tx_stop)
    app.router.add_get('/ft8', ft8_page)
    app.router.add_get('/api/ft8/state', ft8_state)
    app.router.add_get('/api/ft8/tx/state', ft8_tx_state)
    app.router.add_get('/api/ft8/worked', ft8_worked)
    app.router.add_post('/api/ft8/qso/save', ft8_qso_save)
    app.router.add_post('/api/ft8/band', ft8_set_band)
    app.router.add_post('/api/ft8/tx/start', ft8_tx_start)
    app.router.add_post('/api/ft8/tx/stop', ft8_tx_stop)
    app.router.add_get('/api/ping', api_ping)
    app.router.add_get('/api/swr/status', api_swr_status)
    app.router.add_post('/api/swr/reset', api_swr_reset)
    app.router.add_post('/api/pc/shutdown', api_pc_shutdown)
    app.router.add_get('/api/macros', api_macros_get)
    app.router.add_post('/api/macros', api_macros_post)
    app.router.add_get('/ws', ws_handler)
    async def api_log(req):
        try:
            d = await req.json()
        except Exception:
            return web.json_response({'ok': False, 'err': 'los zahtjev'}, status=400)
        call = str(d.get('call', '')).strip().upper()[:10]
        rst = str(d.get('rst', '')).strip().upper()[:3] or '599'
        rstr = str(d.get('rstr', '')).strip().upper()[:3] or '599'   # zadani primljeni raport
        name = str(d.get('name', '')).strip()[:80]
        qth = str(d.get('qth', '')).strip()[:120]
        if not call:
            return web.json_response({'ok': False, 'err': 'nema pozivnog znaka'}, status=400)
        freq = int(radio.state.get('freq') or 0)
        mode = str(radio.state.get('mode') or '')
        if mode in ('USB', 'LSB'):
            mode = 'SSB'  # ADIF MODE: USB/LSB se zapisuju kao SSB
        count = adif_append(call, rst, rstr, freq, mode, app['macro_identity']['mycall'], app['macro_identity']['grid'], name, qth)
        return web.json_response({'ok': True, 'count': count})

    async def log_page(req):
        return web.Response(text=LOG_PAGE, content_type='text/html')

    async def log_worked(req):
        """Provjera duplih QSO-a po bandu i modu; samo citanje ADIF-a."""
        band = str(req.query.get('band', '')).strip().upper()
        mode = str(req.query.get('mode', '')).strip().upper()
        if not re.fullmatch(r'(?:(?:160|80|60|40|30|20|17|15|12|10|6|4|2)M|70CM)', band) or mode not in ('CW', 'SSB', 'FT8', 'FT4', 'AM', 'FM', 'RTTY', 'RTTY-R'):
            return web.json_response({'ok': False, 'error': 'Neispravan band ili mode'}, status=400)
        def normal_mode(m):
            m = m.strip().upper()
            return 'SSB' if m in ('USB', 'LSB', 'SSB') else ('CW' if m in ('CW', 'CW-R') else m)
        def record_band(rec):
            freq = adif_field(rec, 'FREQ').strip()
            if freq:
                try:
                    hz = round(float(freq) * 1_000_000)
                    if hz > 0:
                        return adif_band(hz)
                except (ValueError, OverflowError):
                    pass
            return adif_field(rec, 'BAND').strip().upper()
        try:
            with ADIF_LOCK:
                _, records = adif_load()
            calls = sorted({adif_field(rec, 'CALL').strip().upper() for rec in records
                            if record_band(rec) == band and normal_mode(adif_field(rec, 'MODE')) == mode
                            and adif_field(rec, 'CALL').strip()})
            return web.json_response({'ok': True, 'band': band, 'mode': mode, 'calls': calls})
        except Exception as exc:
            return web.json_response({'ok': False, 'error': str(exc)}, status=500)

    async def log_entries(req):
        try:
            with ADIF_LOCK:
                _, records = adif_load()
            return web.json_response({'ok': True, 'records': [
                {k: adif_field(rec, k) for k in EDIT_FIELDS} for rec in records]})
        except Exception as e:
            return web.json_response({'ok': False, 'err': str(e)}, status=500)

    async def log_update(req):
        try:
            idx = int(req.match_info['index'])
            d = await req.json()
            changes = d.get('fields', {})
            if not isinstance(changes, dict): raise ValueError('Neispravni podaci')
            adif_update(idx, changes)
            return web.json_response({'ok': True})
        except (ValueError, TypeError) as e:
            return web.json_response({'ok': False, 'err': str(e)}, status=400)
        except Exception as e:
            return web.json_response({'ok': False, 'err': str(e)}, status=500)

    async def log_delete(req):
        try:
            idx = int(req.match_info['index'])
            adif_delete(idx)
            return web.json_response({'ok': True})
        except (ValueError, TypeError) as e:
            return web.json_response({'ok': False, 'err': str(e)}, status=400)
        except Exception as e:
            return web.json_response({'ok': False, 'err': str(e)}, status=500)

    app.router.add_get('/log', log_page)
    app.router.add_get('/api/log/worked', log_worked)
    app.router.add_get('/api/log/entries', log_entries)
    app.router.add_put('/api/log/entries/{index}', log_update)
    app.router.add_delete('/api/log/entries/{index}', log_delete)
    app.router.add_post('/api/log', api_log)
    return app


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--port',  default=None, help='COM3 (Silicon Labs CP210x Enhanced COM)')
    ap.add_argument('--yaesu-port', default=None)
    ap.add_argument('--yaesu-audio-in', default='Microphone (8- USB Audio CODEC)')
    ap.add_argument('--yaesu-audio-out', default='Speakers (8- USB Audio CODEC)')
    ap.add_argument('--yaesu-baud', type=int, default=38400)
    ap.add_argument('--baud', type=int, default=115200)
    ap.add_argument('--addr', type=lambda x: int(x, 16), default=0x94, help='CI-V adresa (hex), IC-7300 = 94')
    ap.add_argument('--host', default='0.0.0.0')
    ap.add_argument('--web-port', type=int, default=8080)
    ap.add_argument('--password', default='')
    ap.add_argument('--audio-in', default=None, help='indeks ili ime USB Audio CODEC ulaza (RX, zvuk iz radija)')
    ap.add_argument('--audio-out', default=None, help='indeks ili ime USB Audio CODEC izlaza (TX)')
    ap.add_argument('--gain', type=float, default=3.0, help='IC-7300 RX pojacanje (default 3x); FT-991A uvijek 1x prije RX klizaca')
    ap.add_argument('--keyline', default='RTS', choices=['RTS', 'DTR'],
                    help='serijska linija za USB Keying (CW) - mora odgovarati meniju radija')
    ap.add_argument('--list-audio', action='store_true', help='ispisi audio uredjaje')
    ap.add_argument('--cert', help='cert.pem za HTTPS (potreban za mikrofon izvan localhosta)')
    ap.add_argument('--key', help='key.pem')
    a = ap.parse_args()
    if a.list_audio:
        if sd is None:
            ap.error('pip install numpy sounddevice')
        print(sd.query_devices()); raise SystemExit
    cfg={}
    try:
        saved=json.loads(Path(__file__).with_name('icweb_com.json').read_text(encoding='utf-8'))
        cfg={k:v for k,v in saved.items() if isinstance(v,str) and re.fullmatch(r'COM[1-9][0-9]*',v)}
    except (OSError,ValueError,TypeError,AttributeError): pass
    a.port = a.port or cfg.get('icomCat','COM26')
    a.yaesu_port = a.yaesu_port or cfg.get('yaesuCat','COM32')
    a.audio_in = a.audio_in or 'Microphone (3- USB Audio CODEC)'
    a.audio_out = a.audio_out or 'Speakers (3- USB Audio CODEC)'
    dev = lambda s: int(s) if s is not None and s.isdigit() else s
    audio = Audio(dev(a.audio_in), dev(a.audio_out), gain=a.gain) if (a.audio_in or a.audio_out) and np else None
    if (a.audio_in or a.audio_out) and not np:
        print('UPOZORENJE: numpy/sounddevice nisu instalirani, audio je iskljucen')
    ctx = None
    if a.cert:
        ctx = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        ctx.load_cert_chain(a.cert, a.key)
    print('=' * 60)
    print('  IC-7300 WEB REMOTE', VERSION)
    print('  glavno sucelje:  http://localhost:%d/' % a.web_port)
    print('  CW console:      http://localhost:%d/cw' % a.web_port)
    print('=' * 60)
    rig = RadioSwitch(Radio(a.port, a.baud, a.addr, a.keyline), {'IC-7300':(a.port,a.baud,a.addr,a.keyline),'FT-991A':(a.yaesu_port,a.yaesu_baud,a.addr,a.keyline)})
    object.__setattr__(rig,'yaesu_key_port',cfg.get('yaesuKey','COM33') if cfg.get('yaesuKey','COM33') != a.yaesu_port else 'COM33')
    object.__setattr__(rig, 'audio_profiles', {'IC-7300':(dev(a.audio_in),dev(a.audio_out)), 'FT-991A':(a.yaesu_audio_in,a.yaesu_audio_out)})
    try:
        saved=json.loads(Path(__file__).with_name('icweb_audio.json').read_text(encoding='utf-8'))
        for model in rig.audio_profiles:
            if model in saved and isinstance(saved[model],list) and len(saved[model])==2:
                rig.audio_profiles[model]=saved[model]
        if audio: audio.dev_in,audio.dev_out=rig.audio_profiles[rig.model]
    except (OSError,ValueError,TypeError): pass
    web.run_app(make_app(rig, a.password, audio),
                host=a.host, port=a.web_port, ssl_context=ctx)
