/* ============================================================================
 * Clean Tier-A Example #4: Pure PROC SQL Gold Mart (Autonomous Swarm Ready)
 * ============================================================================ */

libname silver '/data/silver';
libname gold '/data/gold';

proc sql;
    create table gold.product_rate_summary as
    select
        product_code,
        count(*) as position_count,
        round(avg(effective_rate), 4) as avg_rate_bps
    from silver.priced_positions
    group by product_code
    order by product_code;
quit;
