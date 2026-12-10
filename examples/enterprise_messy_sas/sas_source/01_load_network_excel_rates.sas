/* ============================================================================
 * Messy Enterprise Example #1: Network-Drive Excel Reads/Writes + HASH Lookup
 * Real-world SAS pattern that CANNOT run 1:1 on Databricks until re-engineered.
 * ============================================================================ */

libname silver '/data/silver';
libname ovr xlsx 'S:\Risk\manual_overrides.xlsx';

proc import datafile='\\corp-nas\treasury\rate_cards_2026.xlsx'
    out=work.rate_cards
    dbms=xlsx
    replace;
    sheet='Q2_Rates';
    getnames=yes;
run;

data silver.priced_positions;
    if _N_ = 1 then do;
        declare hash h(dataset:'work.rate_cards');
        h.defineKey('product_code');
        h.defineData('base_rate_bps');
        h.defineDone();
    end;
    merge silver.raw_positions(in=a) ovr.override_sheet(in=b);
    by account_id;
    if a;
    rc = h.find();
    effective_rate = coalesce(override_rate_bps, base_rate_bps, 0);
run;

ods excel file='\\corp-nas\exec_reports\weekly_treasury.xlsx' options(sheet_name='Summary');
proc report data=silver.priced_positions nowd;
    column product_code effective_rate;
run;
ods excel close;
