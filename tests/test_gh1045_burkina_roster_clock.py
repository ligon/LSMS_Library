"""Own Burkina EHCVM roster Date grammar, on generated ordinary Wave inputs."""
from collections import Counter
from pathlib import Path
import socket
import warnings

import pandas as pd
import pytest
import lsms_library as ll
import lsms_library.country as engine
from lsms_library import local_tools as lt, datetime_parse as dt
from lsms_library.paths import data_root


C='Burkina_Faso'
SPEC={'datetime':'s00q23a','format':'%Y-%m-%dT%H:%M:%S','calendar':'gregorian','sentinels':['##N/A##']}
COVERS={'2018-19': 's00_me_bfa2018.dta',
        '2021-22': ['Panel/s00_me_bfa2021.dta', {'Cross_Section/s00_me_bfa2021.dta':
                    {'i':['grappe','menage',{'mapping':'cs_i'}]}}]}


def cover(g, starts, tag):
    n=len(starts)
    return pd.DataFrame({'grappe':[g]*n,'menage':list(range(1,n+1)),'s00q23a':starts,
                         's00q23b':[f'{tag}-10-03T17:00:00']*n,'s00q24a':['']*n,
                         's00q24b':['']*n,'s00q25a':['']*n,'s00q25b':['']*n})


def people(g, ages, *, panel=False, cross=False):
    n=len(ages)
    p=pd.DataFrame({'grappe':[g]*n,'menage':list(range(1,n+1)),'s01q01':['Homme']*n,
                    's01q02':['Chef de ménage']*n,'s01q04a':ages,'s01q03a':[1]*n,
                    's01q03b':['Janvier']*n,'s01q03c':[2000]*n,'s01q12':['Oui']*n})
    if panel or cross:
        p['pid']=range(101,101+n)
        p['s01q00aa']='OUI' if panel else None
        if panel:
            p['s01q00b']=None
            p.loc[n-1,['s01q01','s01q02','s01q04a','s01q03a','s01q03b','s01q03c','s01q12']]=None
            p.loc[n-1,['s01q00aa','s01q00b']]=['NON','Invented departure']
    else:
        p['s01q00a']=1
    return p


@pytest.fixture
def stock(monkeypatch,tmp_path):
    monkeypatch.setenv('LSMS_NO_CACHE','1')
    monkeypatch.setenv('LSMS_DATA_DIR',str(tmp_path/'no-cache-output'))
    monkeypatch.delenv('LSMS_DATE_STRICT',raising=False)
    data_root.cache_clear()
    dt._clear_datetime_reports()
    def deny(*args,**kw):
        pytest.fail('generated inputs only; no writer or network')
    monkeypatch.setattr(socket.socket,'connect',deny)
    monkeypatch.setattr(socket,'getaddrinfo',deny)
    monkeypatch.setattr(lt,'to_parquet',deny)
    monkeypatch.setattr(engine,'to_parquet',deny)
    records={
        ('2014','emc2014_p1_individu_27022015.dta'):pd.DataFrame(dict(zd=[21,21],menage=[1,2],
            numind=[1,2], B2=['Masculin','Feminin'],B4=[44,36],B5=['Chef de ménage','Conjoint'],
            B3A=['6 mois ou plus','moins de 6 mois'])),
        ('2018-19','s01_me_bfa2018.dta'):people(15,[None,-1,None,50,None]),
        ('2018-19','s00_me_bfa2018.dta'):cover(15,['2018-07-04T10:00:00','04/07/2018',
                    '##N/A##','2018-07-04T10:00:00',''],'2018'),
        ('2021-22','Panel/s01_me_bfa2021.dta'):people(21,[-1,None,None,50,None],panel=True),
        ('2021-22','Panel/s00_me_bfa2021.dta'):cover(21,['04/07/2021','2021-09-14T09:00:00',
                    '##N/A##','2021-07-04T10:00:00','2021-07-04T10:00:00'],'2021'),
        ('2021-22','Cross_Section/s01_me_bfa2021.dta'):people(21,[None,None,None,50],cross=True),
        ('2021-22','Cross_Section/s00_me_bfa2021.dta'):cover(21,['2021-07-04T10:00:00','08/09/2021',
                    '','2021-07-04T10:00:00'],'2021'),
    }
    trace=[]
    def reader(path, **kwargs):
        parts=Path(path).parts
        j=parts.index('Data')
        key=(parts[j-1],'/'.join(parts[j+1:]))
        assert key in records,(path,key)
        trace.append(key)
        return records[key].copy(deep=True)
    monkeypatch.setattr(lt,'get_dataframe',reader)
    wave=lambda year: ll.Country(C,preload_panel_ids=False)[year]
    yield wave,trace,monkeypatch
    assert not (tmp_path/'no-cache-output').exists()
    data_root.cache_clear()


def elapsed(iso):
    return round((pd.Timestamp(iso)-pd.Timestamp('2000-01-01')).days/365.25,2)


def collect(w):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore',dt.DatetimeParseWarning)
        roster=w.grab_data('household_roster').sort_index(level='i')
        date=w.grab_data('interview_date').xs(1,level='visit').sort_index(level='i')
    return roster,date


def report_for(wave, table, column):
    (report,) = [r for r in dt.datetime_reports(C, table)
                 if (r["wave"], r["column"]) == (wave, column)]
    return report


def only(r,value,col):
    result=r.xs(value,level='i')[col]
    assert len(result)==1
    return result.item()


def test_2018_same_cover_nominal_and_direct_age(stock):
    wave,trace,mp=stock; w=wave('2018-19')
    r=w.resources['household_roster']['df_cover']; d=w.resources['interview_date']
    assert r['file']==d['file']==COVERS['2018-19']
    assert r['idxvars']['i']==d['idxvars']['i']
    assert d['myvars']['int_start']==SPEC
    roster,date=collect(w)
    assert Counter(trace)==Counter({('2018-19','s01_me_bfa2018.dta'):1,('2018-19',COVERS['2018-19']):2})
    assert roster.index.get_level_values('i').tolist()==date.index.get_level_values('i').tolist()==[f'1500{i}' for i in range(1,6)]
    assert roster['Age'].tolist()==[elapsed('2018-07-04'),18,18,50,18]
    assert date['Interview start'].iloc[0]==pd.Timestamp('2018-07-04T10:00:00')
    assert date['Interview start'].iloc[[1,2,4]].isna().all()
    assert r['myvars']['interview_date'] == SPEC
    assert 'interview_date' not in roster
    for table, column in [('interview_date','int_start'), ('household_roster','interview_date')]:
        report = report_for(w.year, table, column)
        assert tuple(report[k] for k in ('unparsed','sentinel','missing')) == (1,1,1)
    with mp.context() as strict:
        strict.setenv('LSMS_DATE_STRICT','1')
        with pytest.raises(dt.DatetimeParseError, match='2018-19/interview_date'):
            w.grab_data('household_roster')
        with pytest.raises(dt.DatetimeParseError,match='2018-19/int_start'):
            w.grab_data('interview_date')


def test_2021_each_component_same_cover_but_no_namespace_cross(stock):
    wave,trace,mp=stock; w=wave('2021-22')
    r=w.resources['household_roster']['df_cover']; d=w.resources['interview_date']
    assert r['file']==d['file']==COVERS['2021-22']
    assert r['idxvars']['i']==d['idxvars']['i']
    assert d['myvars']['int_start']==SPEC
    roster,date=collect(w)
    expected={('2021-22',f'{c}/s0{b}_me_bfa2021.dta'):2-b
              for c in ('Panel','Cross_Section') for b in (0,1)}
    assert Counter(trace)==Counter(expected)
    assert set(roster.index.get_level_values('i'))==set(date.index.get_level_values('i'))
    checks={'21001':('2021-04-07',False),'21002':('2021-09-14',True),
            'CS_21001':('2021-07-04',True),'CS_21002':('2021-08-09',False)}
    for alias,(interpretation,parsed) in checks.items():
        assert only(roster,alias,'Age')==(elapsed(interpretation) if parsed else 21)
        assert (not pd.isna(only(date,alias,'Interview start')))==parsed
        if parsed:
            assert only(date,alias,'Interview start').normalize()==pd.Timestamp(interpretation)
    assert only(roster,'21003','Age')==only(roster,'CS_21003','Age')==21
    assert only(roster,'21004','Age')==only(roster,'CS_21004','Age')==50
    assert only(roster,'21005','Departed') and pd.isna(only(roster,'21005','Age'))
    assert only(roster,'21005','DepartureReason')=='Invented departure'
    assert not only(roster,'CS_21001','Departed') and not any('CS_21005'==i for i in roster.index.get_level_values('i'))
    assert r['myvars']['interview_date'] == SPEC
    assert 'interview_date' not in roster
    for table, column in [('interview_date','int_start'), ('household_roster','interview_date')]:
        report = report_for(w.year, table, column)
        assert tuple(report[k] for k in ('unparsed','sentinel','missing')) == (2,1,1)
    with mp.context() as strict:
        strict.setenv('LSMS_DATE_STRICT','1')
        with pytest.raises(dt.DatetimeParseError, match='2021-22/interview_date'):
            w.grab_data('household_roster')
        with pytest.raises(dt.DatetimeParseError,match='2021-22/int_start'):
            w.grab_data('interview_date')


def test_2014_reported_emc_not_a_calendar_owner(stock):
    wave,trace,mp=stock; w=wave('2014')
    assert 'interview_date' not in w.data_scheme
    assert 'df_cover' not in w.resources['household_roster']
    with mp.context() as strict:
        strict.setenv('LSMS_DATE_STRICT','1')
        r=w.grab_data('household_roster').sort_index(level='i')
    assert r.index.get_level_values('i').tolist()==['EMC_21001','EMC_21002']
    assert r['Age'].tolist()==[44,36] and r['MonthsSpent'].tolist()==[12,0]
    assert trace==[('2014','emc2014_p1_individu_27022015.dta')]
    assert not dt.datetime_reports(C,'household_roster')
