# A tiny SNMP agent so the sandbox has a node with real interfaces: OpenNMS
# collects mib2-interfaces from it, which is what puts ifDescr on the
# onms_resource_attr rows, if_descr on onms_resource_info and the
# onms_resource_ifspeed gauge on the wire. The smoke imports the requisition
# under e2e/opennms/requisitions/ that points at this container.
#
# ifAlias stays empty: net-snmp's released versions do not report a Linux
# interface alias, so the rows carry no ifAlias and the info series no
# if_alias for this node, which is exactly what the docs say about an
# empty value.
FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
RUN apk add --no-cache net-snmp net-snmp-tools
COPY snmpd.conf /etc/snmp/snmpd.conf
EXPOSE 161/udp
CMD ["snmpd", "-f", "-Lo", "-C", "-c", "/etc/snmp/snmpd.conf"]
