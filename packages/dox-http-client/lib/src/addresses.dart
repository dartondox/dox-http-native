import 'dart:io';

/// The addresses of a host in the sequence to try them (RFC 8305, 4):
/// the family of the first address, then the other family, and so on. A
/// host with 8 IPv6 addresses and 8 IPv4 addresses must not send only IPv6
/// addresses to the connect race, as the race holds only a few of them.
List<InternetAddress> interleaveAddresses(List<InternetAddress> found) {
  if (found.length < 2) return found;
  bool v6 = found.first.type == InternetAddressType.IPv6;
  List<InternetAddress> same = <InternetAddress>[];
  List<InternetAddress> other = <InternetAddress>[];
  for (InternetAddress address in found) {
    bool is6 = address.type == InternetAddressType.IPv6;
    (is6 == v6 ? same : other).add(address);
  }
  if (other.isEmpty) return found;
  List<InternetAddress> out = <InternetAddress>[];
  for (int i = 0; i < same.length || i < other.length; i++) {
    if (i < same.length) out.add(same[i]);
    if (i < other.length) out.add(other[i]);
  }
  return out;
}
