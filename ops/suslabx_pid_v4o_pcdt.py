#!/usr/bin/env python3
"""V4O: GO AM PCDT route and chronological geographic DEV audit.
Reuses V4N audit episodes/candidates; trains local rankers on distinct historic
groups, excludes all reservations. No production linkage or TEST consumption.
PCDT proxy is the supplied versioned CID mapping, not a clinical cohort rule.
"""
import os
for _k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[_k]='1'
import argparse,contextlib,fcntl,hashlib,json,math,time
from pathlib import Path
import numpy as np,pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier,RandomForestClassifier
from threadpoolctl import threadpool_limits
import suslabx_pid_v4n_transport as n
m=n.m;f=n.f;g=n.g;b=n.b;d=n.d;e=n.e;need=n.need;sha=n.sha;log=n.log
N_PIN='b22414ce557a448ebf33b0f4578567df8f80da979001373e9c5564f39d184da8'
MAPPING_SOURCE_SHA256='c7088de3e40f6b221310613b5529226b4d441c50583245034b866a25bf6feed3'
CID_MAP={'A23': '129_BRU', 'A230': '129_BRU', 'A231': '129_BRU', 'A232': '129_BRU', 'A233': '129_BRU', 'A238': '129_BRU', 'A239': '129_BRU', 'A300': '061_HAN', 'A301': '061_HAN', 'A302': '061_HAN', 'A303': '061_HAN', 'A304': '061_HAN', 'A305': '061_HAN', 'A308': '061_HAN', 'A309': '061_HAN', 'B160': '066_HEB', 'B161': '066_HEB', 'B162': '066_HEB', 'B169': '066_HEB', 'B170': '066_HEB', 'B171': '067_HCC', 'B180': '066_HEB', 'B181': '066_HEB', 'B182': '067_HCC', 'B342': '015_COV', 'B57': '040_CHA', 'B570': '040_CHA', 'B571': '040_CHA', 'B572': '040_CHA', 'B573': '040_CHA', 'B574': '040_CHA', 'B575': '040_CHA', 'B92': '061_HAN', 'C00': '023_CCP', 'C01': '023_CCP', 'C02': '023_CCP', 'C03': '023_CCP', 'C04': '023_CCP', 'C05': '023_CCP', 'C06': '023_CCP', 'C09': '023_CCP', 'C10': '023_CCP', 'C11': '023_CCP', 'C12': '023_CCP', 'C13': '023_CCP', 'C14': '023_CCP', 'C150': '019_CEE', 'C151': '019_CEE', 'C152': '019_CEE', 'C153': '019_CEE', 'C154': '019_CEE', 'C155': '019_CEE', 'C158': '019_CEE', 'C159': '019_CEE', 'C160': '019_CEE', 'C161': '019_CEE', 'C162': '019_CEE', 'C163': '019_CEE', 'C164': '019_CEE', 'C165': '019_CEE', 'C166': '019_CEE', 'C168': '019_CEE', 'C169': '019_CEE', 'C170': '019_CEE', 'C171': '019_CEE', 'C172': '019_CEE', 'C173': '019_CEE', 'C178': '019_CEE', 'C179': '019_CEE', 'C18': '019_CEE', 'C180': '019_CEE', 'C181': '019_CEE', 'C182': '019_CEE', 'C183': '019_CEE', 'C184': '019_CEE', 'C185': '019_CEE', 'C186': '019_CEE', 'C187': '019_CEE', 'C188': '019_CEE', 'C189': '019_CEE', 'C19': '019_CEE', 'C20': '019_CEE', 'C22': '020_CHE', 'C220': '021_CBP', 'C221': '021_CBP', 'C222': '021_CBP', 'C223': '021_CBP', 'C224': '021_CBP', 'C227': '021_CBP', 'C229': '021_CBP', 'C268': '019_CEE', 'C32': '023_CCP', 'C34': '024_CPU', 'C340': '024_CPU', 'C341': '024_CPU', 'C342': '024_CPU', 'C343': '024_CPU', 'C348': '024_CPU', 'C349': '024_CPU', 'C43': '096_MEL', 'C430': '096_MEL', 'C431': '096_MEL', 'C432': '096_MEL', 'C433': '096_MEL', 'C434': '096_MEL', 'C435': '096_MEL', 'C436': '096_MEL', 'C437': '096_MEL', 'C438': '096_MEL', 'C439': '096_MEL', 'C450': '097_MES', 'C451': '103_OVA', 'C459': '097_MES', 'C474': '019_CEE', 'C481': '019_CEE', 'C493': '019_CEE', 'C500': '018_CMA', 'C501': '018_CMA', 'C502': '018_CMA', 'C503': '018_CMA', 'C504': '018_CMA', 'C505': '018_CMA', 'C506': '018_CMA', 'C508': '018_CMA', 'C509': '018_CMA', 'C56': '103_OVA', 'C570': '103_OVA', 'C61': '004_PRO', 'C64': '017_CRE', 'C710': '124_TCA', 'C711': '124_TCA', 'C712': '124_TCA', 'C713': '124_TCA', 'C714': '124_TCA', 'C715': '124_TCA', 'C716': '124_TCA', 'C717': '124_TCA', 'C718': '124_TCA', 'C719': '124_TCA', 'C73': '016_CDT', 'C786': '103_OVA', 'C810': '094_LHK', 'C811': '094_LHK', 'C812': '094_LHK', 'C813': '094_LHK', 'C817': '094_LHK', 'C819': '094_LHK', 'C820': '093_LIN', 'C821': '093_LIN', 'C822': '093_LIN', 'C827': '093_LIN', 'C829': '093_LIN', 'C833': '092_LDG', 'C835': '088_LLA', 'C844': '090_LHT', 'C900': '099_MMU', 'C901': '099_MMU', 'C902': '099_MMU', 'C910': '088_LLA', 'C915': '090_LHT', 'C920': '089_LMA', 'C921': '089_LMA', 'C923': '089_LMA', 'C924': '089_LMA', 'C925': '089_LMA', 'C927': '089_LMA', 'C930': '089_LMA', 'C931': '089_LMA', 'C935': '088_LLA', 'C937': '089_LMA', 'C940': '089_LMA', 'C942': '089_LMA', 'C943': '089_LMA', 'D03': '096_MEL', 'D030': '096_MEL', 'D031': '096_MEL', 'D032': '096_MEL', 'D033': '096_MEL', 'D034': '096_MEL', 'D035': '096_MEL', 'D036': '096_MEL', 'D037': '096_MEL', 'D038': '096_MEL', 'D039': '096_MEL', 'D075': '004_PRO', 'D180': '062_HEI', 'D250': '087_LEI', 'D251': '087_LEI', 'D252': '087_LEI', 'D460': '114_MIE', 'D461': '114_MIE', 'D464': '114_MIE', 'D467': '114_MIE', 'D472': '099_MMU', 'D500': '006_FER', 'D508': '006_FER', 'D561': '036_FAL', 'D568': '036_FAL', 'D570': '036_FAL', 'D571': '036_FAL', 'D572': '036_FAL', 'D590': '005_AHA', 'D591': '005_AHA', 'D595': '064_HPN', 'D600': '005_AHA', 'D601': '135_SFM', 'D608': '005_AHA', 'D610': '005_AHA', 'D611': '005_AHA', 'D612': '005_AHA', 'D613': '005_AHA', 'D618': '005_AHA', 'D66': '063_HAF', 'D683': '063_HAF', 'D688': '123_TVG', 'D693': '109_PTI', 'D70': '005_AHA', 'D721': '113_SHM', 'D75': '004_PRO', 'D800': '076_ANT', 'D801': '076_ANT', 'D803': '076_ANT', 'D805': '076_ANT', 'D806': '076_ANT', 'D807': '076_ANT', 'D808': '076_ANT', 'D830': '076_ANT', 'D832': '076_ANT', 'D838': '076_ANT', 'D841': '007_ANG', 'E030': '073_HPC', 'E031': '073_HPC', 'E10': '030_DM2', 'E100': '029_DM1', 'E101': '029_DM1', 'E102': '029_DM1', 'E103': '029_DM1', 'E104': '029_DM1', 'E105': '029_DM1', 'E106': '029_DM1', 'E107': '029_DM1', 'E108': '029_DM1', 'E109': '029_DM1', 'E11': '030_DM2', 'E112': '030_DM2', 'E113': '030_DM2', 'E114': '030_DM2', 'E115': '030_DM2', 'E116': '030_DM2', 'E117': '030_DM2', 'E118': '030_DM2', 'E119': '030_DM2', 'E12': '030_DM2', 'E13': '030_DM2', 'E14': '030_DM2', 'E200': '072_HIP', 'E201': '072_HIP', 'E208': '072_HIP', 'E220': '003_ACR', 'E221': '070_HIC', 'E228': '108_PUB', 'E230': '082_IAH', 'E232': '031_DIN', 'E233': '082_IAH', 'E250': '069_HAC', 'E271': '082_IAH', 'E272': '082_IAH', 'E273': '082_IAH', 'E274': '082_IAH', 'E282': '117_POL', 'E550': '038_DRC', 'E559': '038_DRC', 'E643': '038_DRC', 'E66': '112_SOB', 'E660': '112_SOB', 'E661': '112_SOB', 'E662': '112_SOB', 'E668': '112_SOB', 'E669': '112_SOB', 'E700': '058_FEN', 'E701': '058_FEN', 'E721': '074_HOM', 'E740': '045_POM', 'E752': '042_GAU', 'E754': '132_LC2', 'E760': '100_MC1', 'E761': '101_MC2', 'E762': '102_MC4', 'E780': '032_DIS', 'E781': '032_DIS', 'E782': '032_DIS', 'E783': '032_DIS', 'E784': '032_DIS', 'E785': '032_DIS', 'E786': '032_DIS', 'E788': '032_DIS', 'E800': '133_POR', 'E801': '133_POR', 'E802': '133_POR', 'E830': '046_WIL', 'E831': '111_SFE', 'E833': '038_DRC', 'E840': '059_FCI', 'E841': '059_FCI', 'E848': '059_FCI', 'E850': '128_AAT', 'E851': '106_PAF', 'E858': '128_AAT', 'E889': '026_DBI', 'E892': '072_HIP', 'F000': '039_DAZ', 'F001': '039_DAZ', 'F002': '039_DAZ', 'F171': '119_TAB', 'F172': '119_TAB', 'F173': '119_TAB', 'F200': '057_EQZ', 'F201': '057_EQZ', 'F202': '057_EQZ', 'F203': '057_EQZ', 'F204': '057_EQZ', 'F205': '057_EQZ', 'F206': '057_EQZ', 'F208': '057_EQZ', 'F250': '122_TEZ', 'F251': '122_TEZ', 'F252': '122_TEZ', 'F311': '120_BIP', 'F312': '120_BIP', 'F313': '120_BIP', 'F314': '120_BIP', 'F315': '120_BIP', 'F316': '120_BIP', 'F317': '120_BIP', 'F70': '025_DFI', 'F71': '025_DFI', 'F72': '025_DFI', 'F73': '025_DFI', 'F78': '025_DFI', 'F780': '025_DFI', 'F781': '025_DFI', 'F788': '025_DFI', 'F789': '025_DFI', 'F79': '025_DFI', 'F840': '022_AUT', 'F841': '022_AUT', 'F843': '022_AUT', 'F845': '022_AUT', 'F848': '022_AUT', 'F900': '121_TDH', 'F901': '121_TDH', 'F908': '121_TDH', 'F909': '121_TDH', 'G041': '054_ESP', 'G120': '014_AME', 'G121': '014_AME', 'G122': '051_ELA', 'G20': '044_PKS', 'G243': '033_DFE', 'G244': '033_DFE', 'G245': '033_DFE', 'G248': '033_DFE', 'G300': '039_DAZ', 'G301': '039_DAZ', 'G308': '039_DAZ', 'G35': '052_EMU', 'G400': '050_EPI', 'G401': '050_EPI', 'G402': '050_EPI', 'G403': '050_EPI', 'G404': '050_EPI', 'G405': '050_EPI', 'G406': '050_EPI', 'G407': '050_EPI', 'G408': '050_EPI', 'G513': '033_DFE', 'G518': '033_DFE', 'G610': '116_GUI', 'G700': '098_MIA', 'G702': '098_MIA', 'G800': '054_ESP', 'G801': '054_ESP', 'G802': '054_ESP', 'G811': '054_ESP', 'G821': '054_ESP', 'G824': '054_ESP', 'H150': '125_UVE', 'H186': '134_RAD', 'H201': '125_UVE', 'H301': '125_UVE', 'H302': '125_UVE', 'H308': '125_UVE', 'H353': '027_MAC', 'H360': '030_DM2', 'H401': '060_GLA', 'H402': '060_GLA', 'H403': '060_GLA', 'H404': '060_GLA', 'H405': '060_GLA', 'H406': '060_GLA', 'H408': '060_GLA', 'I10': '131_HAS', 'I15': '131_HAS', 'I200': '081_INF', 'I201': '081_INF', 'I210': '081_INF', 'I211': '081_INF', 'I212': '081_INF', 'I213': '081_INF', 'I214': '081_INF', 'I219': '081_INF', 'I220': '081_INF', 'I221': '081_INF', 'I228': '081_INF', 'I229': '081_INF', 'I230': '081_INF', 'I231': '081_INF', 'I232': '081_INF', 'I233': '081_INF', 'I234': '081_INF', 'I235': '081_INF', 'I236': '081_INF', 'I238': '081_INF', 'I240': '081_INF', 'I248': '081_INF', 'I249': '081_INF', 'I270': '071_HAP', 'I272': '071_HAP', 'I278': '071_HAP', 'I500': '083_ICR', 'I501': '083_ICR', 'I509': '083_ICR', 'I630': '001_AVI', 'I631': '001_AVI', 'I632': '001_AVI', 'I633': '001_AVI', 'I634': '001_AVI', 'I635': '001_AVI', 'I636': '001_AVI', 'I638': '001_AVI', 'I639': '001_AVI', 'I650': '001_AVI', 'I651': '001_AVI', 'I652': '001_AVI', 'I653': '001_AVI', 'I658': '001_AVI', 'I659': '001_AVI', 'I660': '001_AVI', 'I661': '001_AVI', 'I662': '001_AVI', 'I663': '001_AVI', 'I664': '001_AVI', 'I668': '001_AVI', 'I669': '001_AVI', 'I690': '054_ESP', 'I691': '054_ESP', 'I692': '054_ESP', 'I693': '054_ESP', 'I694': '054_ESP', 'I698': '054_ESP', 'I712': '008_ATD', 'I820': '123_TVG', 'I821': '123_TVG', 'I822': '123_TVG', 'I823': '123_TVG', 'I828': '123_TVG', 'J440': '037_DPO', 'J441': '037_DPO', 'J448': '037_DPO', 'J450': '013_ASM', 'J451': '013_ASM', 'J458': '013_ASM', 'J848': '091_LIM', 'K070': '129_DCB', 'K076': '129_DCB', 'K231': '040_CHA', 'K500': '041_CRN', 'K501': '041_CRN', 'K508': '041_CRN', 'K510': '110_RET', 'K512': '110_RET', 'K513': '110_RET', 'K515': '110_RET', 'K518': '110_RET', 'K743': '021_CBP', 'K754': '065_HAU', 'K860': '084_IPE', 'K861': '084_IPE', 'K900': '034_DCE', 'K903': '084_IPE', 'K931': '040_CHA', 'L123': '049_EPM', 'L200': '130_DAT', 'L208': '130_DAT', 'L400': '107_PSO', 'L401': '107_PSO', 'L404': '107_PSO', 'L408': '107_PSO', 'L680': '117_POL', 'L700': '002_ACN', 'L701': '002_ACN', 'L708': '002_ACN', 'L732': '068_HIS', 'L930': '095_LES', 'L931': '095_LES', 'M021': '011_ART', 'M023': '011_ART', 'M032': '011_ART', 'M036': '011_ART', 'M050': '012_ARU', 'M051': '012_ARU', 'M052': '012_ARU', 'M053': '012_ARU', 'M058': '012_ARU', 'M060': '012_ARU', 'M068': '012_ARU', 'M070': '010_APS', 'M072': '010_APS', 'M073': '010_APS', 'M080': '009_AIJ', 'M081': '009_AIJ', 'M082': '009_AIJ', 'M083': '009_AIJ', 'M084': '009_AIJ', 'M088': '009_AIJ', 'M089': '009_AIJ', 'M16': '047_CRO', 'M160': '047_CRO', 'M161': '047_CRO', 'M164': '047_CRO', 'M165': '047_CRO', 'M166': '047_CRO', 'M167': '047_CRO', 'M169': '047_CRO', 'M17': '047_CRO', 'M170': '047_CRO', 'M171': '047_CRO', 'M172': '047_CRO', 'M173': '047_CRO', 'M174': '047_CRO', 'M175': '047_CRO', 'M179': '047_CRO', 'M313': '136_VAA', 'M314': '136_VAA', 'M315': '136_VAA', 'M316': '136_VAA', 'M317': '136_VAA', 'M318': '136_VAA', 'M321': '095_LES', 'M328': '095_LES', 'M330': '028_DEP', 'M331': '028_DEP', 'M332': '028_DEP', 'M340': '053_ESS', 'M341': '053_ESS', 'M348': '053_ESS', 'M45': '055_ANC', 'M468': '055_ANC', 'M471': '056_ESS', 'M472': '056_ESS', 'M478': '056_ESS', 'M800': '105_OST', 'M801': '105_OST', 'M802': '105_OST', 'M803': '105_OST', 'M804': '105_OST', 'M805': '105_OST', 'M808': '105_OST', 'M810': '105_OST', 'M811': '105_OST', 'M812': '105_OST', 'M813': '105_OST', 'M814': '105_OST', 'M815': '105_OST', 'M816': '105_OST', 'M818': '105_OST', 'M820': '105_OST', 'M821': '105_OST', 'M828': '105_OST', 'M830': '038_DRC', 'M831': '038_DRC', 'M832': '038_DRC', 'M833': '038_DRC', 'M838': '038_DRC', 'M858': '105_OST', 'M880': '043_PAG', 'M888': '043_PAG', 'N040': '115_SNP', 'N041': '115_SNP', 'N042': '115_SNP', 'N043': '115_SNP', 'N044': '115_SNP', 'N045': '115_SNP', 'N046': '115_SNP', 'N047': '115_SNP', 'N048': '115_SNP', 'N049': '115_SNP', 'N180': '038_DRC', 'N182': '038_DRC', 'N183': '038_DRC', 'N184': '038_DRC', 'N185': '038_DRC', 'N188': '038_DRC', 'N250': '038_DRC', 'N393': '080_URI', 'N394': '080_URI', 'N800': '048_END', 'N801': '048_END', 'N802': '048_END', 'N803': '048_END', 'N804': '048_END', 'N805': '048_END', 'N808': '048_END', 'O100': '131_HAS', 'O104': '131_HAS', 'O109': '131_HAS', 'O13': '131_HAS', 'O14': '131_HAS', 'O16': '131_HAS', 'O223': '123_TVG', 'O225': '123_TVG', 'Q150': '060_GLA', 'Q674': '129_DCB', 'Q754': '129_DCB', 'Q780': '104_OSI', 'Q800': '075_ICT', 'Q801': '075_ICT', 'Q802': '075_ICT', 'Q803': '075_ICT', 'Q808': '075_ICT', 'Q809': '075_ICT', 'Q810': '049_EPM', 'Q811': '049_EPM', 'Q812': '049_EPM', 'Q818': '049_EPM', 'Q819': '049_EPM', 'Q870': '129_DCB', 'Q960': '118_TUR', 'Q961': '118_TUR', 'Q962': '118_TUR', 'Q963': '118_TUR', 'Q964': '118_TUR', 'Q968': '118_TUR', 'R32': '080_URI', 'R521': '047_CRO', 'R522': '047_CRO', 'T454': '111_SFE', 'T573': '085_ITC', 'T60': '086_ITA', 'T630': '127_OFI', 'T632': '126_ESC', 'T650': '085_ITC', 'T652': '119_TAB', 'T860': '035_ENX', 'T861': '079_REN', 'T862': '077_CAR', 'T864': '078_ITH', 'T905': '054_ESP', 'T908': '054_ESP', 'U04': '015_COV', 'U049': '015_COV', 'U071': '015_COV', 'U072': '015_COV', 'X20': '127_OFI', 'X22': '126_ESC', 'X48': '086_ITA', 'X68': '086_ITA', 'X87': '086_ITA', 'Y18': '086_ITA', 'Z720': '119_TAB', 'Z940': '079_REN', 'Z941': '077_CAR', 'Z944': '078_ITH', 'Z948': '005_AHA'}
FEATS=['base','pc','base_rank','cep_rank','pc_rank','routes','rarity','bg','bc','lag','same_cnes','same_mun','same_med','same_cid','same_reg','same_dose','overlap_pc','target_pc_n','anchor_pc_n','med_j','cid_j','reg_j','dose_j','cn_j','mun_j','qty_diff','peso_diff','altura_diff','log_hist','target_nm','pool','pc_pool']
def wilson(k,n):
    if n<=0:return 0.,1.
    z=1.959963984540054;p=k/n;den=1+z*z/n;mid=(p+z*z/(2*n))/den;h=z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/den
    return max(0.,mid-h),min(1.,mid+h)
def safe_metric(t,accepted):
    known=t.known.to_numpy(bool);good=t.correct.to_numpy(bool);a=np.asarray(accepted,bool)
    ck=int((a&known&good).sum());wk=int((a&known&~good).sum());wu=int((a&~known).sum());nk=int(known.sum());nu=len(t)-nk;na=ck+wk+wu
    pr=ck/max(1,na);lo=wilson(ck,na)[0];r=ck/max(1,nk);w=wk/max(1,nk)
    q=wu/max(1,nu);qu=wilson(wu,nu)[1]
    for reason in ('NATURAL','MASKED'):
        z=(~known)&t.unknown_reason.eq(reason).to_numpy();nn=int(z.sum());err=int((a&z).sum())
        if nn>=400:q=max(q,err/nn);qu=max(qu,wilson(err,nn)[1])
    def pp(p,r,w,q):
        den=p*(r+w)+(1-p)*q;return p*r/den if den else 0.
    ppv=pp(.05,r,w,q);bound=pp(.05,wilson(ck,nk)[0],wilson(wk,nk)[1],qu)
    ok=na>=400 and nk>=400 and nu>=400 and pr>=.995 and lo>=.99 and wilson(wu,nu)[1]<=.01 and ppv>=.99
    return dict(groups=len(t),known=nk,unknown=nu,accepted=na,correct=ck,wrong_known=wk,wrong_unknown=wu,precision=pr,ci95_lower=lo,
        recall=r,ppv_05=ppv,ppv_05_bound_diagnostic=bound,pass_gate=bool(ok))
def map_table(db):
    df=pd.DataFrame(list(CID_MAP.items()),columns=['cid','pcdt'])
    db.register('_map',df);db.execute('CREATE TEMP TABLE cid_map AS SELECT * FROM _map');db.unregister('_map')
def pcsql(table,idc,where=''):
    return f"""SELECT x.{idc},list_sort(list_distinct(list(m.pcdt))) pcdts
    FROM {table} x CROSS JOIN unnest(x.cids) u(cid) JOIN cid_map m ON u.cid=m.cid {where} GROUP BY x.{idc}"""
def route_keys(table,id,expand):
    # Multiple memberships, no mandatory equality in the union.
    vals=[('CN','cneses'),('MU','muns'),('MD','meds')]
    parts=[]
    for route,col in vals:
        parts.append(f"""SELECT DISTINCT x.{id} id,'{route}' route,
           concat('{route}:',q.pcdt,':',x.sx,':',cast(floor((x.blo+x.bhi)/24.0) AS INTEGER)+d.delta,':',v.loc) ky
           FROM {table} x,unnest(x.pcdts) q(pcdt),unnest(list_slice(x.{col},1,4)) v(loc),
           (VALUES { '(-1),(0),(1)' if expand else '(0)'}) d(delta)
           WHERE x.sx IN (1,2) AND x.blo IS NOT NULL AND x.bhi IS NOT NULL AND v.loc IS NOT NULL""")
    return ' UNION ALL '.join(parts)
def ov(a,c,col):return f'list_count(list_intersect({a}.{col},{c}.{col}))'
def jac(a,c,col):
    x=ov(a,c,col);return f'coalesce({x}::DOUBLE/nullif(list_count({a}.{col})+list_count({c}.{col})-{x},0),0)'
def make_block(a,pl,sp,held,base,targ,out):
    out.mkdir(parents=True,exist_ok=True,mode=0o700);p=out/'pairs.parquet';t=out/'targets.parquet';mark=out/'done.json'
    aps,tps,aa,ta=d.paths(a,pl)
    src=[b.checked(a.v2,x) for x in aps+tps+aa+ta]+[b.stat(x) for x in (sp,held,base,targ)]
    fp=dict(manifest=a.msha,plan=pl,sources=src,frequency=a.frequency,cap=a.cap,recent=a.recent)
    if mark.exists():
        x=e.loadj(mark);need(x['fingerprint']==fp and b.stat(p)==x['pairs'] and b.stat(t)==x['targets'],'PCDT block checkpoint')
        return p,t,x['diag']
    db=g.connect(a,out/'spill')
    try:
        map_table(db)
        db.execute(f"""CREATE TEMP TABLE tar0 AS SELECT x.* EXCLUDE(ref),v.known,v.unknown_reason,v.truth,v.union_n old_pool,v.ncand old_base_pool,v.cep_n old_cep_pool
            FROM {b.pq(tps)} x JOIN {b.pq([targ])} v ON x.eid=v.eid AND x.ref=v.truth""")
        need(db.execute('SELECT count(*) FROM tar0').fetchone()[0]==db.execute('SELECT count(*) FROM '+b.pq([targ])).fetchone()[0],'target grain')
        db.execute('CREATE TEMP TABLE tc AS '+pcsql('tar0','eid'))
        db.execute("CREATE TEMP TABLE tar AS SELECT t.*,coalesce(c.pcdts,[]::VARCHAR[]) pcdts FROM tar0 t LEFT JOIN tc c USING(eid)")
        # Identical blinded open-set mask as the original generator.
        db.execute(f"""CREATE TEMP TABLE ar0 AS SELECT x.* FROM {b.pq(aps)} x JOIN {b.pq(aa)} v USING(ref)
           WHERE v.ok AND NOT EXISTS (SELECT 1 FROM {b.pq([held])} h WHERE h.ref=x.ref)
           AND NOT (x.ref IN (SELECT ref FROM {b.pq([sp])}) AND hash('v3_open:'||x.ref)%5=0)""")
        db.execute("""CREATE TEMP TABLE bounds AS SELECT ref,max(blo) blo,min(bhi) bhi,bit_or(sx) sx,count(*) ne
          FROM ar0 GROUP BY ref""")
        need(db.execute('SELECT count(*) FROM tar t WHERE t.known IS DISTINCT FROM EXISTS(SELECT 1 FROM bounds a WHERE a.ref=t.truth)').fetchone()[0]==0,'known/masked reference mismatch')
        db.execute(f"""CREATE TEMP TABLE ar1 AS SELECT * FROM ar0 QUALIFY
             row_number() OVER(PARTITION BY ref ORDER BY m1 DESC,eid)=1""")
        db.execute(f"""CREATE TEMP TABLE ae AS SELECT * FROM ar0 QUALIFY
             row_number() OVER(PARTITION BY ref ORDER BY m1 DESC,eid)<={int(a.recent)}""")
        db.execute('DROP TABLE ar0')
        db.execute('CREATE TEMP TABLE ac AS '+pcsql('ae','eid'))
        db.execute("CREATE TEMP TABLE anc AS SELECT x.*,coalesce(c.pcdts,[]::VARCHAR[]) pcdts FROM ae x LEFT JOIN ac c USING(eid)")
        db.execute('CREATE TEMP TABLE tk AS '+route_keys('tar','eid',True))
        db.execute('CREATE TEMP TABLE ak AS SELECT DISTINCT k.* FROM ('+route_keys('anc','ref',False)+') k SEMI JOIN (SELECT DISTINCT ky FROM tk) t USING(ky)')
        db.execute(f"""CREATE TEMP TABLE freq AS SELECT ky,count(DISTINCT id) nf FROM ak GROUP BY ky
          HAVING count(DISTINCT id)<={int(a.frequency)}""")
        db.execute("""CREATE TEMP TABLE hits AS
         SELECT t.id eid,k.id ref,count(DISTINCT t.route) routes,min(f.nf) rarity
         FROM tk t JOIN freq f USING(ky) JOIN ak k USING(ky) GROUP BY 1,2""")
        db.execute("""CREATE TEMP TABLE pc_rank AS WITH c AS (
          SELECT h.*,greatest(q.blo-t.bhi,t.blo-q.bhi,0) bg,abs((q.blo+q.bhi-t.blo-t.bhi)/2.0) bc,
             t.m0-r.m1 lag,
             list_count(list_intersect(t.meds,r.meds)) med,
             list_count(list_intersect(t.cneses,r.cneses)) cn,
             list_count(list_intersect(t.regimens,r.regimens)) rg
          FROM hits h JOIN tar t USING(eid) JOIN bounds q USING(ref) JOIN ar1 r USING(ref)
          WHERE q.sx=t.sx AND greatest(q.blo-t.bhi,t.blo-q.bhi,0)<=6 AND t.m0-r.m1 BETWEEN 0 AND 24)
          SELECT *,count(*) OVER(PARTITION BY eid) pc_pool,
          row_number() OVER(PARTITION BY eid ORDER BY bg,rg DESC,med DESC,cn DESC,routes DESC,rarity,bc,lag,ref) pc_rank
          FROM c""")
        # Existing V3+CEP shortlist is unchanged; compare on identical groups.
        db.execute(f"""CREATE TEMP TABLE old AS SELECT p.eid,p.ref,p.base_rank,p.cep_rank
          FROM {b.pq([base])} p JOIN tar t USING(eid) JOIN bounds q USING(ref)""")
        db.execute(f"""CREATE TEMP TABLE u AS SELECT coalesce(o.eid,r.eid) eid,coalesce(o.ref,r.ref) ref,
          (o.eid IS NOT NULL)::INTEGER base,(r.eid IS NOT NULL)::INTEGER pc,
          coalesce(o.base_rank,129) base_rank,coalesce(o.cep_rank,129) cep_rank,
          coalesce(r.pc_rank,129) pc_rank,coalesce(r.routes,0) routes,coalesce(r.rarity,999) rarity
          FROM old o FULL JOIN (SELECT * FROM pc_rank WHERE pc_rank<={int(a.cap)}) r USING(eid,ref)""")
        db.execute("""CREATE TEMP TABLE pc_stats AS SELECT eid,max(pc_pool) pc_pool FROM pc_rank GROUP BY eid""")
        db.execute("""CREATE TEMP TABLE sizes AS SELECT eid,count(*) pool FROM u GROUP BY eid""")
        db.execute("""CREATE TEMP TABLE pch AS SELECT a.ref,list_sort(list_distinct(flatten(list(a.pcdts)))) pcdts FROM anc a
         SEMI JOIN (SELECT DISTINCT ref FROM u) w USING(ref) GROUP BY a.ref""")
        expr={'bg':'greatest(q.blo-v.bhi,v.blo-q.bhi,0)','bc':'abs((q.blo+q.bhi-v.blo-v.bhi)/2.0)','lag':'v.m0-r.m1',
          'overlap_pc':"list_count(list_intersect(v.pcdts,c.pcdts))",'target_pc_n':'list_count(v.pcdts)','anchor_pc_n':'list_count(c.pcdts)',
          'qty_diff':'abs(ln(1+greatest(r.qty,0))-ln(1+greatest(v.qty,0)))','peso_diff':'abs(r.peso-v.peso)','altura_diff':'abs(r.altura-v.altura)',
          'log_hist':'ln(1+q.ne)','target_nm':'v.nm','pool':'s.pool','pc_pool':'coalesce(z.pc_pool,0)'}
        for short,col in [('cnes','cneses'),('mun','muns'),('med','meds'),('cid','cids'),('reg','regimens'),('dose','dose_patterns')]:
            expr['same_'+short]=f'({ov("r","v",col)}>0)::INTEGER'
            expr[{'cnes':'cn','mun':'mun','med':'med','cid':'cid','reg':'reg','dose':'dose'}[short]+'_j']=jac('r','v',col)
        fs=[x for x in FEATS if x not in ('base','pc','base_rank','cep_rank','pc_rank','routes','rarity')]
        need(set(fs)==set(expr),'feature contract')
        b.copy(db,p,'''SELECT u.*,(u.ref=v.truth AND v.known)::INTEGER y,'''+','.join(expr[x]+' AS '+x for x in fs)+'''
         FROM u JOIN tar v USING(eid) JOIN bounds q USING(ref) JOIN ar1 r ON u.ref=r.ref
         LEFT JOIN pch c ON u.ref=c.ref JOIN sizes s ON u.eid=s.eid LEFT JOIN pc_stats z ON u.eid=z.eid''')
        b.copy(db,t,f"SELECT v.eid,v.truth,v.known,v.unknown_reason,v.pcdts,v.old_pool,v.old_base_pool,v.old_cep_pool,coalesce(s.pc_pool,0) AS full_pc_pool,{int(a.cap)} pc_cap FROM tar v LEFT JOIN pc_stats s USING(eid)")
        diag=db.execute("""WITH c AS (SELECT u.eid,bool_or(u.ref=t.truth AND base=1) old_hit,
          bool_or(u.ref=t.truth AND pc=1) pc_hit,bool_or(u.ref=t.truth) union_hit FROM u JOIN tar t USING(eid) GROUP BY u.eid)
          SELECT count(*) groups,count(*) FILTER(WHERE known) known,count(*) FILTER(WHERE list_count(pcdts)>0) mapped,
          count(*) FILTER(WHERE known AND old_hit) old_hit,count(*) FILTER(WHERE known AND pc_hit) pc_hit,
          count(*) FILTER(WHERE known AND union_hit) union_hit FROM tar LEFT JOIN c USING(eid)""").fetchone()
        result=dict(zip(('groups','known','mapped','old_hit','pc_hit','union_hit'),map(int,diag)))
        need(db.execute('SELECT count(*) FROM '+b.pq([p])).fetchone()[0]==db.execute('SELECT count(*) FROM u').fetchone()[0],'candidate grain')
        b.verify(src);e.atomic(mark,dict(fingerprint=fp,pairs=b.stat(p),targets=b.stat(t),diag=result))
        return p,t,result
    finally:db.close()
def sample_train(a,plans,held,audit_targets):
    db=g.connect(a,a.output/'spill');out=a.p/'samples';out.mkdir(exist_ok=True,mode=0o700)
    need(audit_targets,'missing V4N audit')
    try:
        db.execute(f"CREATE TEMP TABLE excluded AS SELECT DISTINCT ref FROM {b.pq([held])} UNION SELECT DISTINCT truth FROM {b.pq(audit_targets)}")
        ret=[]
        for z,pl in reversed(list(plans.items())):
            _,tar,_,au=d.paths(a,pl)
            db.execute(f"""CREATE OR REPLACE TEMP TABLE elig AS SELECT t.eid,t.ref FROM {b.pq(tar)} t JOIN {b.pq(au)} q USING(ref)
            WHERE q.ok AND NOT EXISTS(SELECT 1 FROM excluded x WHERE t.ref=x.ref)
            AND {g.bucket('t.ref')}<90
            QUALIFY row_number() OVER(PARTITION BY t.ref ORDER BY hash('v4o_episode:'||t.eid),t.eid)=1""")
            count=int(db.execute('SELECT count(*) FROM elig').fetchone()[0]);sz=min(a.train_groups,count)
            log('TRAIN_SAMPLE',z,sz,'/',count)
            if sz<800:continue
            for i in range(0,sz,a.chunk):
                p=out/f'{z}_{i//a.chunk:03d}.parquet';mark=p.with_suffix('.json')
                q=f"SELECT eid,ref FROM elig ORDER BY hash('v4o_train:'||ref),ref LIMIT {min(a.chunk,sz-i)} OFFSET {i}"
                if mark.exists():
                    x=e.loadj(mark);need(x['manifest']==a.msha and x['stat']==b.stat(p),'train sample checkpoint')
                    need(db.execute(f'SELECT count(*) FROM (({q}) EXCEPT ALL SELECT * FROM {b.pq([p])})').fetchone()[0]==0,'train sample changed')
                else:b.copy(db,p,q);e.atomic(mark,dict(manifest=a.msha,stat=b.stat(p)))
                db.execute(f'INSERT INTO excluded SELECT ref FROM {b.pq([p])}');ret.append((z,pl,p,min(a.chunk,sz-i)))
        return ret
    finally:db.close()
def frame(a,blocks):
    # Block grain is scenario + episode. Historical target people are disjoint.
    pf=[];tf=[]
    db=g.connect(a,a.output/'spill')
    try:
        for name,p,t in blocks:
            x=db.execute('SELECT * FROM '+b.pq([p])).fetchdf();y=db.execute('SELECT * FROM '+b.pq([t])).fetchdf()
            x[FEATS]=x[FEATS].astype(np.float32);x['y']=x['y'].astype(np.int8)
            x['gid']=name+':'+x.eid;y['gid']=name+':'+y.eid;y['scenario']=name.split('_M')[0]
            pf.append(x[['gid','ref','y']+FEATS]);tf.append(y[['gid','eid','truth','known','unknown_reason','pcdts','scenario','old_pool','old_base_pool','old_cep_pool','full_pc_pool','pc_cap']])
    finally:db.close()
    t=pd.concat(tf,ignore_index=True);p=pd.concat(pf,ignore_index=True)
    need(t.gid.is_unique and t.truth.is_unique and not p.duplicated(['gid','ref']).any(),'group grain')
    t['fold']=t.truth.map(lambda x:int(hashlib.sha256(('v4o:'+x).encode()).hexdigest()[:12],16)%5)
    p['fold']=p.gid.map(t.set_index('gid').fold)
    return p,t
def top_frame(p,t,scores,route):
    x=p[['gid','ref','y','bg','lag','base','pc']].copy();x['score']=scores
    x=x.sort_values(['gid','score','ref'],ascending=[True,False,True],kind='stable')
    x['rank']=x.groupby('gid',sort=False).cumcount()
    x['pool']=x.groupby('gid',sort=False).gid.transform('size')
    sec=x.loc[x['rank']==1].set_index('gid').score
    x=x.loc[x['rank']==0].copy();x['margin']=x.score-x.gid.map(sec).fillna(0)
    x=x.rename(columns={'y':'correct'}).drop(columns=['ref','rank'])
    y=t.merge(x,on='gid',how='left',validate='one_to_one');y['correct']=y.correct.fillna(0).astype(bool)
    y['eligible']=y.score.notna()&y.bg.le(2)&y.lag.between(0,6)&y.margin.gt(1e-9)&y.pool.le(64)&y.old_pool.le(64)&y.old_base_pool.le(64)&y.old_cep_pool.le(64)
    if route=='UNION':y['eligible'] &= y.full_pc_pool.le(y.pc_cap)
    return y
def mask(t,cut):
    return t.eligible.to_numpy(bool)&t.score.ge(cut[0]).to_numpy()&t.margin.ge(cut[1]).to_numpy()
def choose(t):
    best=None;near=None
    for cut in (.5,.7,.8,.9,.95,.97,.98,.99,.995,.998,.999,.9995,.9999):
        for mar in (.01,.05,.1,.2,.3,.5):
            z=(cut,mar);met=safe_metric(t,mask(t,z))
            if met['pass_gate'] and (best is None or met['correct']>best[1]['correct']):best=(z,met)
            if met['precision']>=.995 and met['ppv_05']>=.99 and (near is None or met['correct']>near[1]['correct']):near=(z,met)
    return best,near
def asx(p,fs):return np.nan_to_num(p[fs].to_numpy(dtype=np.float32),nan=-1,posinf=-1,neginf=-1)
BASE_FEATS=[x for x in FEATS if x not in ('pc','pc_rank','routes','rarity','overlap_pc','target_pc_n','anchor_pc_n','pc_pool')]
def fit_predict(a,p,cal,au,route):
    fs=BASE_FEATS if route=='BASE' else FEATS
    # Hard negatives: up to 12 per target, prioritizing candidate routes/ranks.
    pos=p[p.y==1];ne=p[p.y==0].copy();ne['_r']=ne[['base_rank','cep_rank']+(['pc_rank'] if route=='UNION' else [])].min(axis=1)
    ne=ne.sort_values(['gid','_r','bg','ref'],kind='stable').groupby('gid',sort=False).head(12).drop(columns='_r')
    tr=pd.concat([pos,ne],ignore_index=True);X=asx(tr,fs);Y=tr.y.to_numpy(np.int8)
    need(Y.sum()>=100 and (Y==0).sum()>=100,'insufficient labelled pairs')
    w=np.where(Y==1,1.,3/np.maximum(1,(1-tr.y).groupby(tr.gid).transform('sum').to_numpy()))
    models={'HGB':HistGradientBoostingClassifier(max_iter=180,max_leaf_nodes=31,min_samples_leaf=25,l2_regularization=4,random_state=24),
          'RF':RandomForestClassifier(n_estimators=160,max_depth=20,min_samples_leaf=4,max_features=.7,n_jobs=a.ml_threads,random_state=24)}
    res={}
    for name,model in models.items():
        with threadpool_limits(limits=a.ml_threads):model.fit(X,Y,sample_weight=w);res[name]=(model.predict_proba(asx(cal,fs))[:,1] if len(cal) else np.empty(0),model.predict_proba(asx(au,fs))[:,1] if len(au) else np.empty(0))
    res['ENS']=tuple((x+y)/2 for x,y in zip(res['HGB'],res['RF']))
    return res
def audit_models(a,train,audit):
    p,t=train;q,u=audit;need(not set(t.truth)&set(u.truth),'training/audit overlap')
    rows=[];preds={};coh=[];done=True;skipped=[]
    for route in ('BASE','UNION'):
        pp=p[p.base.eq(1)].copy() if route=='BASE' else p
        qq=q[q.base.eq(1)].copy() if route=='BASE' else q
        if route=='BASE':
            pp['pool']=pp.groupby('gid',sort=False).gid.transform('size');qq['pool']=qq.groupby('gid',sort=False).gid.transform('size')
        if not done:break
        for fold in range(5):
            cache=a.p/f'audit_{route}_{fold}.joblib';old=g.cached(a,cache)
            if old is not None:
                rows.extend(old['rows'])
                for name,at in old['preds'].items():preds.setdefault((route,name),[]).append(at)
                continue
            if time.monotonic()-a.start>=60*a.budget_min:done=False;break
            tr=pp[pp.fold.ne(fold)];ca=pp[pp.fold.eq(fold)];cu=t[t.fold.eq(fold)]
            va=qq[qq.fold.eq(fold)];vu=u[u.fold.eq(fold)]
            if len(cu)<800 or len(tr)<1000 or tr.y.sum()<100:
                skipped.append((route,fold));log('FOLD_INSUFFICIENT',route,fold,len(cu),int(tr.y.sum()));continue
            scores=fit_predict(a,tr,ca,va,route);start_idx=len(rows);fold_preds={}
            for name,(sc,sv) in scores.items():
                ct=top_frame(ca,cu,sc,route);at=top_frame(va,vu,sv,route)
                best,near=choose(ct);cut=best[0] if best else (2.,2.)
                accepted=mask(at,cut)
                for phase,tt,aa in [('CAL',ct,mask(ct,cut)),('AUDIT_V4N',at,accepted)]:
                    rows.append(dict(route=route,model=name,fold=fold,phase=phase,score_min=cut[0],margin_min=cut[1],calibrated=bool(best),
                        exploratory_cal_correct=near[1]['correct'] if near else 0,**safe_metric(tt,aa)))
                at=at.copy();at['accepted']=accepted;preds.setdefault((route,name),[]).append(at);fold_preds[name]=at
            g.save(a,cache,dict(rows=rows[start_idx:],preds=fold_preds))
            b.save_tsv(a.output/'folds.tsv',rows);log('FOLD',route,fold,len(cu),len(vu))
    agg=[]
    for (route,name),fs in preds.items():
        at=pd.concat(fs,ignore_index=True);need(at.truth.is_unique,'audit group duplicated')
        for z,v in [('ALL',at)]+list(at.groupby('scenario')):
            agg.append(dict(route=route,model=name,scenario=z,**safe_metric(v,v.accepted.to_numpy(bool))))
            for pc,gp in v.explode('pcdts').dropna(subset=['pcdts']).groupby('pcdts'):
                if len(gp)>=100:coh.append(dict(route=route,model=name,scenario=z,pcdt=pc,**safe_metric(gp,gp.accepted.to_numpy(bool))))
    b.save_tsv(a.output/'metricas.tsv',agg);b.save_tsv(a.output/'pcdt.tsv',coh);return rows,coh,done,skipped
def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--output',type=Path)
    ap.add_argument('--train-groups',type=int,default=30000);ap.add_argument('--chunk',type=int,default=10000)
    ap.add_argument('--frequency',type=int,default=128);ap.add_argument('--cap',type=int,default=64);ap.add_argument('--recent',type=int,default=3)
    ap.add_argument('--memory',default='22GB');ap.add_argument('--sql-threads',type=int,default=1);ap.add_argument('--ml-threads',type=int,default=10)
    ap.add_argument('--budget-min',type=int,default=240);ap.add_argument('--self-test',action='store_true')
    a=ap.parse_args();os.umask(0o077);f.verify();need(sha(n.__file__)==N_PIN and sha(m.__file__)==n.M_PIN and sha(f.__file__)==n.h.F_PIN and sha(g.__file__)==n.h.G_PIN,'parent code')
    if a.self_test:
        import tempfile
        from unittest.mock import patch
        need(len(CID_MAP)==674 and len(set(FEATS))==len(FEATS),'map/feature contract')
        t=pd.DataFrame(dict(known=[True]*500+[False]*500,correct=[True]*500+[False]*500,unknown_reason=['KNOWN']*500+['NATURAL']*500))
        need(safe_metric(t,[True]*500+[False]*500)['pass_gate'],'metric positive')
        need(not safe_metric(t,[True]*1000)['pass_gate'],'metric negative')
        with tempfile.TemporaryDirectory(prefix='v4o_selftest_') as tmp:
            root=Path(tmp);a.v2=root;a.msha='synthetic'
            db=g.connect(a,root/'spill')
            try:
                rs=[r[0] for r in db.execute("SELECT r FROM (SELECT 'synthetic_'||i::VARCHAR r,i FROM range(100) x(i)) WHERE hash('v3_open:'||r)%5<>0 ORDER BY i LIMIT 3").fetchall()]
                r1,r2,r3=rs
                rec=lambda eid,ref,m0,m1: dict(eid=eid,ref=ref,m0=m0,m1=m1,sx=1,blo=24000,bhi=24001,cids=['I630'],cneses=['c'],muns=['m'],meds=['d'],regimens=['r'],dose_patterns=['z'],qty=1.,peso=60.,altura=160.,nm=1)
                frames={
                    'anc':pd.DataFrame([rec('A',r1,24500,24501),rec('B',r2,24500,24501)]),
                    'tar':pd.DataFrame([rec('X',r1,24502,24502),rec('Y',r3,24502,24502)]),
                    'aa':pd.DataFrame({'ref':[r1,r2],'ok':[True,True]}),
                    'ta':pd.DataFrame({'ref':[r1,r3],'ok':[True,True]}),
                    'sample':pd.DataFrame({'eid':['X','Y'],'ref':[r1,r3]}),
                    'held':pd.DataFrame({'ref':['unrelated']}),
                    'base':pd.DataFrame({'eid':['X','Y'],'ref':[r2,r2],'base_rank':[1,1],'cep_rank':[129,129]}),
                    'targets':pd.DataFrame({'eid':['X','Y'],'truth':[r1,r3],'known':[True,False],'unknown_reason':['KNOWN','NATURAL'],'union_n':[1,1],'ncand':[1,1],'cep_n':[0,0]})}
                paths={}
                for name,df in frames.items():
                    db.register('synth',df);p=root/(name+'.parquet');b.copy(db,p,'SELECT * FROM synth');db.unregister('synth');paths[name]=p
            finally:db.close()
            with patch.object(d,'paths',return_value=([paths['anc']],[paths['tar']],[paths['aa']],[paths['ta']])),patch.object(b,'checked',side_effect=lambda _,p:b.stat(p)):
                p,t,r=make_block(a,{'uf':'GO'},paths['sample'],paths['held'],paths['base'],paths['targets'],root/'out')
            need(r['groups']==2 and r['known']==1 and r['old_hit']==0 and r['pc_hit']==1 and r['union_hit']==1,'synthetic retrieval')
        log('SELFTEST_OK V4O: full synthetic route, old-vs-union, gold gate');return
    need(a.output and 1000<=a.train_groups<=100000 and 1000<=a.chunk<=20000 and 32<=a.frequency<=512 and 16<=a.cap<=64 and 1<=a.recent<=6 and 1<=a.ml_threads<=10 and a.sql_threads==1,'args')
    a.root=Path('/dados/abertos/suslabx/state/identity');a.v4n=a.root/'pid_v4n_20261224'
    for key,name in [('v2','med_traj_v2_go_sp_20261213'),('v3','med_traj_v3_go_sp_20261215'),('v4b','pid_v4b_dev_20261218'),('v4d','pid_v4d_20261220'),('v4e','pid_v4e_20261221')]:setattr(a,key,a.root/name)
    need(all(not a.output.resolve().is_relative_to(x.resolve()) and not x.resolve().is_relative_to(a.output.resolve()) for x in [a.v2,a.v3,a.v4b,a.v4d,a.v4e,a.v4n]),'new output required')
    a.start=time.monotonic();a.output.mkdir(parents=True,exist_ok=True,mode=0o700);a.p=a.output/'private';a.p.mkdir(exist_ok=True,mode=0o700)
    status=e.loadj(a.v4n/'status.json');prev=e.loadj(a.v4n/'manifest.json')
    need(status['status']=='V4N_COMPLETE' and not status['test_consumed'] and status['production_assignments']==0 and prev['code']==N_PIN,'V4N provenance')
    cfg=e.loadj(a.v3/'manifest.json')['config'];a.plans=cfg['plans'];a.params={k:cfg[k] for k in ('broad_freq','strong_freq','max_candidates')}
    plans={z:dict(a.plans[z+'_GO']) for z in ('FIT_A','FIT_B','FIT_C')}
    held=a.v4n/'private'/'samples'/'held_union.parquet';mark=e.loadj(held.with_suffix('.json'));need(mark['stat']==b.stat(held) and mark['manifest']==sha(a.v4n/'manifest.json'),'held provenance')
    b.verify(prev['reserved']+prev['previous'])
    blocks=[]
    for p in sorted((a.v4n/'private'/'blocks').glob('*')):
        name=p.name;z=name.split('_M')[0];idx=int(name.split('_M')[-1]);sp=a.v4n/'private'/'samples'/f'{z}_{idx:03d}.parquet'
        base=p/'v4'/'features.parquet';targ=p/'v4'/'targets.parquet'
        ck=e.loadj(p/'v4'/'done.json');need(ck['fingerprint']['plan']==status['plans'][z],'V4N plan')
        b.verify(ck['fingerprint']['sources']);need((p/'result.joblib').is_file(),'incomplete V4N shard')
        blocks.append((name,status['plans'][z],sp,base,targ))
    need(blocks,'no V4N blocks')
    sources=[b.stat(x) for _,_,sp,bp,t in blocks for x in (sp,bp,t)]+[b.stat(held)]
    for pl in plans.values():sources += [b.checked(a.v2,x) for pp in d.paths(a,pl) for x in pp]
    fp=dict(code=sha(__file__),parent=sha(a.v4n/'manifest.json'),parent_status=sha(a.v4n/'status.json'),sources=sources,plans=plans,
      mapping=MAPPING_SOURCE_SHA256,train_groups=a.train_groups,chunk=a.chunk,frequency=a.frequency,cap=a.cap,recent=a.recent,memory=a.memory,sql_threads=a.sql_threads,ml_threads=a.ml_threads)
    def report(state,**kw):e.atomic(a.output/'status.json',dict(status=state,production_assignments=0,test_consumed=False,independent_test_required=True,elapsed_minutes=round((time.monotonic()-a.start)/60,2),**kw))
    with contextlib.ExitStack() as stack:
        for path in (a.v4n,a.output):
            fd=stack.enter_context((path/'.lock').open('a' if path==a.output else 'rb'));fcntl.flock(fd,(fcntl.LOCK_EX if path==a.output else fcntl.LOCK_SH)|fcntl.LOCK_NB)
        p=a.output/'manifest.json'
        if p.exists():need(e.loadj(p)==json.loads(json.dumps(fp)),'manifest changed')
        else:e.atomic(p,fp)
        a.msha=sha(p);b.connect=g.connect;report('V4O_RUNNING')
        rows=[];audit=[]
        for name,pl,sp,bp,t in blocks:
            x,y,r=make_block(a,pl,sp,held,bp,t,a.p/'audit'/name);audit.append((name,x,y));rows.append(dict(phase='AUDIT_V4N',block=name,**r))
            b.save_tsv(a.output/'blocagem.tsv',rows);log('PCDT_AUDIT',name,r)
        train=[];audit_targets=[t for _,_,_,_,t in blocks]
        held_train=a.p/'held_train.parquet';hm=held_train.with_suffix('.json')
        if hm.exists():
            x=e.loadj(hm);need(x['manifest']==a.msha and x['stat']==b.stat(held_train),'training held checkpoint')
        else:
            db=g.connect(a,a.output/'spill')
            try:b.copy(db,held_train,f'SELECT ref FROM {b.pq([held])} UNION SELECT DISTINCT truth FROM {b.pq(audit_targets)}')
            finally:db.close()
            e.atomic(hm,dict(manifest=a.msha,stat=b.stat(held_train)))
        for z,pl,sp,sz in sample_train(a,plans,held_train,audit_targets):
            if time.monotonic()-a.start>=60*a.budget_min:report('V4O_BUDGET_STOP',stage='BLOCKS');return
            name=sp.stem.replace('_0','_M0');out=a.p/'train'/name;out.mkdir(parents=True,exist_ok=True,mode=0o700)
            side=n.sidecars(a,pl);base,t,_,_=g.pair_block(a,pl,sp,held_train,out/'v3',out/'v4',side,sz,True)
            x,y,r=make_block(a,pl,sp,held_train,base,t,out/'pcdt');train.append((name,x,y));rows.append(dict(phase='TRAIN_HIST',block=name,**r))
            b.save_tsv(a.output/'blocagem.tsv',rows);log('PCDT_TRAIN',name,r)
        if not train:report('V4O_INSUFFICIENT_TRAIN');return
        tr=frame(a,train);au=frame(a,audit);need(not set(tr[1].truth)&set(au[1].truth),'train/audit overlap')
        # Aggregate route retrieval by PCDT (multiple entries allowed); no individual export.
        coverage=[]
        q,u=au
        for z,v in u.groupby('scenario'):
            sub=q[q.gid.isin(v.gid)&q.y.eq(1)]
            for pc,gp in v.explode('pcdts').dropna(subset=['pcdts']).groupby('pcdts'):
                if len(gp)<100:continue
                r=sub[sub.gid.isin(gp.gid)]
                coverage.append(dict(scenario=z,pcdt=pc,groups=len(gp),known=int(gp.known.sum()),base_hit=r[r.base.eq(1)].gid.nunique(),pcdt_hit=r[r.pc.eq(1)].gid.nunique(),union_hit=r.gid.nunique()))
        b.save_tsv(a.output/'pcdt_blocagem.tsv',coverage)
        folds,coh,done,skipped=audit_models(a,tr,au);b.verify(sources)
        report(('V4O_COMPLETE' if not skipped else 'V4O_PARTIAL_FOLDS') if done else 'V4O_BUDGET_STOP',fold_results=len(folds),skipped_folds=skipped,train_groups=len(tr[1]),audit_groups=len(au[1]),mapping_scope='CID proxy only',warning='Historical DEV calibration across five target-group folds; GO V4N is exposed DEV, not independent. Fold policies selected only on historical held fold. No production.')
if __name__=='__main__':main()
