import 'dart:io';

import 'package:dox_http_client/src/addresses.dart';
import 'package:test/test.dart';

InternetAddress v6(int n) => InternetAddress('2001:db8::$n');
InternetAddress v4(int n) => InternetAddress('192.0.2.$n');

void main() {
  test('addresses of both families take turns', () {
    // www.google.com: 8 IPv6 addresses, then 8 IPv4 addresses
    List<InternetAddress> found = <InternetAddress>[
      for (int i = 1; i <= 8; i++) v6(i),
      for (int i = 1; i <= 8; i++) v4(i),
    ];
    List<InternetAddress> out = interleaveAddresses(found);
    expect(out.length, 16);
    // the first 8, all the race gets, have both families
    List<InternetAddress> race = out.take(8).toList();
    expect(
      race.where((InternetAddress a) => a.type == InternetAddressType.IPv4),
      hasLength(4),
    );
    expect(out.take(4), <InternetAddress>[v6(1), v4(1), v6(2), v4(2)]);
  });

  test('the first family stays first, one family stays as it is', () {
    expect(
      interleaveAddresses(<InternetAddress>[v4(1), v4(2), v6(1)]),
      <InternetAddress>[v4(1), v6(1), v4(2)],
    );
    List<InternetAddress> same = <InternetAddress>[v6(1), v6(2), v6(3)];
    expect(interleaveAddresses(same), same);
    expect(interleaveAddresses(<InternetAddress>[v6(1)]), hasLength(1));
  });
}
