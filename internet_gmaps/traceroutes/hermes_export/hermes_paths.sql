-- Fastest IPv4 forward traceroute per (M-Lab site, client metro, client AS) for one HERMES partition.
-- Forward path = M-Lab server -> client; hops carry HERMES's own AS / geolocation / IXP enrichment.
-- HERMES naming: src_* = the CLIENT (src_asn = client network), dst_* = the M-Lab SERVER (dst_asn = its network).
WITH t AS (
  SELECT
    id, dst_site, dst_asn, dst_lat, dst_lon, dst_city, dst_country,
    src_metro, src_lat, src_lon, src_city, src_country, src_asn, src_asn_name,
    traceroute_rtt,
    ARRAY(SELECT AS STRUCT h.ttl, h.addr, h.rtts, h.associated_asn, h.associated_ixp,
                            h.latitude, h.longitude, h.place, h.cc, h.geo_source, h.distance_rtt_check
          FROM UNNEST(forward_updated_node_details) h ORDER BY h.ttl) AS hops
  FROM `mlab-collaboration.hermes_union.events_with_as_and_geoloc`
  WHERE partition_date = @day
    AND ip_version = 'v4'
    AND traceroute_rtt > 0
    AND dst_lat IS NOT NULL AND src_lat IS NOT NULL
)
SELECT * EXCEPT (rn) FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY dst_site, src_metro, src_asn ORDER BY traceroute_rtt, id) AS rn
  FROM t
) WHERE rn = 1
