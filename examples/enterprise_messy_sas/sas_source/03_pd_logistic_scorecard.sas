/* ============================================================================
 * Messy Enterprise Example #3: Statistical PROC LOGISTIC + Email Shellout
 * ============================================================================ */

libname silver '/data/silver';
libname gold '/data/gold';

proc logistic data=silver.priced_positions outmodel=gold.pd_model;
    model default_flag(event='1') = effective_rate ltv_ratio dti_ratio;
run;

filename notify email to='risk-committee@corp.internal' subject='PD Model Complete';
data _null_;
    file notify;
    put 'PD model run finished.';
run;
