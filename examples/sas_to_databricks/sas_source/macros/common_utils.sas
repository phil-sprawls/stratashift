/* ============================================================================
 * Enterprise Retail Credit Risk — Shared SAS Macros & Custom Formats
 * ============================================================================ */

%let as_of_date = '30JUN2026'd;

proc format;
    value $region_fmt
        'NE' = 'Northeast'
        'MW' = 'Midwest'
        'SO' = 'South'
        'WE' = 'West'
        other = 'Unknown';

    value risk_band
        .        = 'UNSCORED'
        low -< 30 = 'LOW'
        30  -< 65 = 'MEDIUM'
        65  - high = 'HIGH';
run;

%macro standardize_id(in_col=, out_col=);
    &out_col. = compress(upcase(strip(&in_col.)), , 'ka');
%mend standardize_id;

%macro calc_delinquency_bucket(dpd_col=, out_col=);
    length &out_col. $16;
    if missing(&dpd_col.) or &dpd_col. <= 0 then &out_col. = 'CURRENT';
    else if &dpd_col. <= 30 then &out_col. = 'DPD_1_30';
    else if &dpd_col. <= 60 then &out_col. = 'DPD_31_60';
    else if &dpd_col. <= 90 then &out_col. = 'DPD_61_90';
    else &out_col. = 'DPD_90_PLUS';
%mend calc_delinquency_bucket;
