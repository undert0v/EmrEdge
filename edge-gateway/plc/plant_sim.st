PROGRAM PlantSimulation
  VAR
    running AT %QX0.0 : BOOL := TRUE;
    fault AT %QX0.1 : BOOL := FALSE;
    counter AT %QW0 : UINT := 0;
    temperature AT %QW10 : INT := 250;
  END_VAR

  VAR
    step_timer : TON;
    t_angle : REAL := 0.0;
    sine_component : REAL;
    noise_seed : INT := 7;
    noise_offset : INT := 0;
  END_VAR

  (* Timer to trigger periodic simulation cycle every 200 ms *)
  step_timer(IN := NOT step_timer.Q, PT := T#200ms);

  IF step_timer.Q THEN
    (* Counter increments if machine is running *)
    IF running AND NOT fault THEN
      IF counter >= 65535 THEN
        counter := 0;
      ELSE
        counter := counter + 1;
      END_IF;
    END_IF;

    (* Progress sine wave angle in radians (0 to ~2*pi) *)
    t_angle := t_angle + 0.05;
    IF t_angle >= 6.283185 THEN
      t_angle := 0.0;
    END_IF;

    (* Sine wave around 25.0 °C with +/- 5.0 °C amplitude *)
    sine_component := 25.0 + (5.0 * SIN(t_angle));

    (* Pseudo-random noise simulation (-8 to +8 units, i.e., -0.8 °C to +0.8 °C) *)
    noise_seed := (noise_seed * 17 + 11) MOD 101;
    noise_offset := (noise_seed MOD 17) - 8;

    (* Temperature register scaled by 0.1 °C (e.g. 25.4 °C -> 254) *)
    temperature := REAL_TO_INT(sine_component * 10.0) + noise_offset;
  END_IF;
END_PROGRAM

CONFIGURATION Config0
  RESOURCE Res0 ON PLC
    TASK TaskMain(INTERVAL := T#50ms, PRIORITY := 0);
    PROGRAM Inst0 WITH TaskMain : PlantSimulation;
  END_RESOURCE
END_CONFIGURATION
