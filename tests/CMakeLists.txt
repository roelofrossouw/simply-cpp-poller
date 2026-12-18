set(SC_TEST_LINK_LIBRARIES sc-poller)

add_sc_test(basics LABELS unit)
add_sc_test(state LABELS unit)
add_sc_test(runner LABELS unit)
add_sc_test(output LABELS unit)
add_sc_test(http LABELS unit)
add_sc_test(program LABELS unit)
